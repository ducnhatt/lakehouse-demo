import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from common.notifier import send_discord_alert
from common.quarantine import DEFAULT_QUARANTINE_TABLE, quarantine_bad_batch

BRONZE_METADATA_COLUMNS = frozenset(
    {"_processing_time", "_ingestion_ts", "_ingestion_run_id"}
)

VALID_COLUMN_MODES = frozenset({"evolve", "freeze", "discard_value"})
VALID_DATA_TYPE_MODES = frozenset({"freeze", "evolve", "discard_value"})
VALID_MISSING_COLUMN_MODES = frozenset({"freeze", "evolve"})

DEFAULT_CONTRACTS_DIR = (
    Path(__file__).resolve().parent.parent / "contracts" / "bronze"
)
SCHEMA_CONTRACT_EXIT_CODE = 42


class SchemaContractViolation(RuntimeError):
    """Raised when an incoming source schema breaks a frozen contract rule."""


@dataclass(frozen=True)
class SchemaContract:
    table: str
    columns: str = "evolve"
    data_type: str = "freeze"
    missing_columns: str = "freeze"
    quarantine: bool = True
    quarantine_table: str = DEFAULT_QUARANTINE_TABLE
    pinned_columns: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.columns not in VALID_COLUMN_MODES:
            raise ValueError(
                f"Invalid columns mode '{self.columns}'. "
                f"Expected one of {sorted(VALID_COLUMN_MODES)}."
            )
        if self.data_type not in VALID_DATA_TYPE_MODES:
            raise ValueError(
                f"Invalid data_type mode '{self.data_type}'. "
                f"Expected one of {sorted(VALID_DATA_TYPE_MODES)}."
            )
        if self.missing_columns not in VALID_MISSING_COLUMN_MODES:
            raise ValueError(
                f"Invalid missing_columns mode '{self.missing_columns}'. "
                f"Expected one of {sorted(VALID_MISSING_COLUMN_MODES)}."
            )


@dataclass(frozen=True)
class SchemaDiff:
    new_columns: dict[str, str]
    missing_columns: dict[str, str]
    type_mismatches: dict[str, tuple[str, str]]  # col -> (expected, actual)


def load_bronze_contract(
    target_table: str,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
) -> SchemaContract | None:
    """Load the JSON schema contract for a Bronze target table, if one exists."""
    table_name = target_table.split(".")[-1]
    contract_path = contracts_dir / f"{table_name}.json"
    if not contract_path.exists():
        print(
            f"No schema contract found at {contract_path}; "
            f"skipping contract check for {target_table}."
        )
        return None

    with contract_path.open("r", encoding="utf-8") as handle:
        raw = json.load(handle)

    return SchemaContract(
        table=raw.get("table", table_name),
        columns=raw.get("columns", "evolve"),
        data_type=raw.get("data_type", "freeze"),
        missing_columns=raw.get("missing_columns", "freeze"),
        quarantine=raw.get("quarantine", True),
        quarantine_table=raw.get("quarantine_table", DEFAULT_QUARANTINE_TABLE),
        pinned_columns=raw.get("pinned_columns", {}),
    )


def _schema_to_map(schema, exclude: frozenset[str] = frozenset()) -> dict[str, str]:
    """Convert a Spark StructType into {column_name: spark_sql_type}."""
    return {
        f.name: f.dataType.simpleString()
        for f in schema.fields
        if f.name not in exclude
    }


def _check_pinned_columns(
    incoming_map: dict[str, str],
    contract: SchemaContract,
) -> tuple[list[str], set[str]]:
    """Verify critical pinned columns exist and match their contracted types."""
    violations: list[str] = []
    violated_cols: set[str] = set()
    for col_name, expected_type in contract.pinned_columns.items():
        if col_name not in incoming_map:
            violations.append(
                f"Pinned column '{col_name}' ({expected_type}) is missing from source."
            )
            violated_cols.add(col_name)
        elif incoming_map[col_name] != expected_type:
            violations.append(
                f"Pinned column '{col_name}' type mismatch: "
                f"expected '{expected_type}', got '{incoming_map[col_name]}'."
            )
            violated_cols.add(col_name)
    return violations, violated_cols


def _diff_schemas(
    incoming_map: dict[str, str],
    baseline_map: dict[str, str],
) -> SchemaDiff:
    """Compare incoming source columns against the existing Iceberg table columns."""
    new_columns = {
        col: dtype for col, dtype in incoming_map.items() if col not in baseline_map
    }
    missing_columns = {
        col: dtype for col, dtype in baseline_map.items() if col not in incoming_map
    }
    type_mismatches = {
        col: (baseline_map[col], incoming_map[col])
        for col in baseline_map
        if col in incoming_map and baseline_map[col] != incoming_map[col]
    }
    return SchemaDiff(
        new_columns=new_columns,
        missing_columns=missing_columns,
        type_mismatches=type_mismatches,
    )


def _evolve_iceberg_add_columns(
    spark,
    target_table: str,
    new_columns: dict[str, str],
) -> None:
    """Add evolved columns to an existing Iceberg table via ALTER TABLE."""
    col_defs = ", ".join(
        f"`{col_name}` {spark_type}" for col_name, spark_type in new_columns.items()
    )
    alter_sql = f"ALTER TABLE {target_table} ADD COLUMNS ({col_defs})"
    print(f"Schema contract evolving Iceberg table: {alter_sql}")
    spark.sql(alter_sql)


def _notify_schema_violation(
    source_table: str,
    target_table: str,
    processing_time: datetime,
    violations: list[str],
    contract: SchemaContract,
    incident_id: str,
    quarantine_status: str,
    run_id: str | None = None,
) -> None:
    bullet_list = "\n".join(f"• {item}" for item in violations)
    fields: dict[str, str] = {
        "Source": f"`{source_table}`",
        "Target": f"`{target_table}`",
        "Start Hour": f"`{processing_time.isoformat()}`",
        "Incident ID": f"`{incident_id}`",
        "Quarantine": quarantine_status,
        "Policy": (
            f"columns=`{contract.columns}`, "
            f"data_type=`{contract.data_type}`, "
            f"missing_columns=`{contract.missing_columns}`"
        ),
    }
    if run_id:
        fields["Run ID"] = f"`{run_id}`"
    fields["Violations"] = bullet_list

    send_discord_alert(
        title=f"Schema contract violation: {contract.table}",
        description="Bronze ingestion was blocked before writing to Iceberg.",
        severity="CRITICAL",
        fields=fields,
        source="spark-schema-contract",
    )


def _notify_schema_drift(
    source_table: str,
    target_table: str,
    processing_time: datetime,
    contract: SchemaContract,
    cols_to_add: dict[str, str],
    cols_to_drop: list[str],
    cols_to_null: dict[str, str],
    run_id: str | None = None,
) -> None:
    fields: dict[str, str] = {
        "Source": f"`{source_table}`",
        "Target": f"`{target_table}`",
        "Start Hour": f"`{processing_time.isoformat()}`",
    }
    if run_id:
        fields["Run ID"] = f"`{run_id}`"
    if cols_to_add:
        fields["Added Columns (evolve)"] = "\n".join(
            f"• `{col}` (`{dtype}`)" for col, dtype in cols_to_add.items()
        )
    if cols_to_drop:
        fields["Discarded Columns (discard_value)"] = "\n".join(
            f"• `{col}`" for col in cols_to_drop
        )
    if cols_to_null:
        fields["Null-Filled Columns"] = "\n".join(
            f"• `{col}` (`{dtype}`)" for col, dtype in cols_to_null.items()
        )

    send_discord_alert(
        title=f"Schema drift handled: {contract.table}",
        description="Bronze ingestion applied schema contract actions and continued.",
        severity="WARNING",
        fields=fields,
        source="spark-schema-contract",
    )


def _handle_violation(
    spark,
    rows,
    source_table: str,
    target_table: str,
    processing_time: datetime,
    violations: list[str],
    incoming_map: dict[str, str],
    contract: SchemaContract,
    run_id: str | None = None,
) -> None:
    """Quarantine the bad batch (if enabled), alert Discord, and raise."""
    incident_id = uuid.uuid4().hex[:12]

    if contract.quarantine:
        try:
            quarantined_count = quarantine_bad_batch(
                spark=spark,
                rows=rows,
                source_table=source_table,
                target_table=target_table,
                processing_time=processing_time,
                violations=violations,
                incoming_schema=incoming_map,
                incident_id=incident_id,
                run_id=run_id,
                quarantine_table=contract.quarantine_table,
            )
            if quarantined_count > 0:
                quarantine_status = (
                    f"{quarantined_count} row(s) -> `{contract.quarantine_table}`"
                )
            else:
                quarantine_status = (
                    f"0 rows (empty window; table `{contract.quarantine_table}`)"
                )
        except Exception as exc:
            print(f"[quarantine] Failed to quarantine bad batch: {exc}")
            quarantine_status = f"FAILED ({exc})"
    else:
        quarantine_status = "Disabled"

    _notify_schema_violation(
        source_table=source_table,
        target_table=target_table,
        processing_time=processing_time,
        violations=violations,
        contract=contract,
        incident_id=incident_id,
        quarantine_status=quarantine_status,
        run_id=run_id,
    )
    raise SchemaContractViolation(
        f"Schema contract violation for {target_table} (incident_id={incident_id}):\n- "
        + "\n- ".join(violations)
    )


def enforce_schema_contract(
    spark,
    rows,
    source_table: str,
    target_table: str,
    processing_time: datetime,
    contract: SchemaContract,
    run_id: str | None = None,
):
    """Validate incoming DataFrame against the contract and live Iceberg baseline."""
    incoming_map = _schema_to_map(rows.schema)

    # 1. Always check pinned columns (including on initial table creation).
    violations, pinned_violated_cols = _check_pinned_columns(incoming_map, contract)

    # 2. Initial load: table does not exist yet, so only pinned columns apply.
    if not spark.catalog.tableExists(target_table):
        if violations:
            _handle_violation(
                spark=spark,
                rows=rows,
                source_table=source_table,
                target_table=target_table,
                processing_time=processing_time,
                violations=violations,
                incoming_map=incoming_map,
                contract=contract,
                run_id=run_id,
            )
        print(
            f"Schema contract passed for {target_table} "
            "(initial load; pinned columns verified)."
        )
        return rows

    # 3. Compare incoming schema against existing Iceberg source columns.
    baseline_map = _schema_to_map(
        spark.table(target_table).schema,
        exclude=BRONZE_METADATA_COLUMNS,
    )
    diff = _diff_schemas(incoming_map, baseline_map)

    cols_to_add: dict[str, str] = {}
    cols_to_drop: list[str] = []
    cols_to_null: dict[str, str] = {}

    # 3a. Missing columns
    if diff.missing_columns:
        if contract.missing_columns == "freeze":
            for col_name, expected_type in diff.missing_columns.items():
                if col_name not in pinned_violated_cols:
                    violations.append(
                        f"Missing column '{col_name}' (was '{expected_type}' in {target_table})."
                    )
        elif contract.missing_columns == "evolve":
            cols_to_null.update(diff.missing_columns)

    # 3b. Data type changes
    if diff.type_mismatches:
        if contract.data_type == "freeze":
            for col_name, (expected, actual) in diff.type_mismatches.items():
                if col_name not in pinned_violated_cols:
                    violations.append(
                        f"Data type changed for '{col_name}': "
                        f"expected '{expected}', got '{actual}'."
                    )
        elif contract.data_type == "discard_value":
            for col_name, (expected, _actual) in diff.type_mismatches.items():
                cols_to_null[col_name] = expected
        elif contract.data_type == "evolve":
            raise NotImplementedError(
                "data_type='evolve' (Iceberg type widening / variant columns) "
                "is not implemented yet."
            )

    # 3c. New columns
    if diff.new_columns:
        if contract.columns == "freeze":
            for col_name, dtype in diff.new_columns.items():
                violations.append(
                    f"Unexpected new column '{col_name}' ('{dtype}') in source."
                )
        elif contract.columns == "discard_value":
            cols_to_drop.extend(diff.new_columns.keys())
        elif contract.columns == "evolve":
            cols_to_add.update(diff.new_columns)

    # 4. Quarantine, alert, and fail fast BEFORE mutating Iceberg if any frozen rule failed.
    if violations:
        _handle_violation(
            spark=spark,
            rows=rows,
            source_table=source_table,
            target_table=target_table,
            processing_time=processing_time,
            violations=violations,
            incoming_map=incoming_map,
            contract=contract,
            run_id=run_id,
        )

    # 5. Apply approved schema actions.
    if cols_to_drop:
        print(f"Schema contract discarding new columns on {target_table}: {cols_to_drop}")
        rows = rows.drop(*cols_to_drop)

    if cols_to_null:
        from pyspark.sql import functions as F

        print(f"Schema contract null-filling columns on {target_table}: {cols_to_null}")
        for col_name, expected_type in cols_to_null.items():
            rows = rows.withColumn(col_name, F.lit(None).cast(expected_type))

    if cols_to_add:
        _evolve_iceberg_add_columns(spark, target_table, cols_to_add)

    if cols_to_add or cols_to_drop or cols_to_null:
        _notify_schema_drift(
            source_table=source_table,
            target_table=target_table,
            processing_time=processing_time,
            contract=contract,
            cols_to_add=cols_to_add,
            cols_to_drop=cols_to_drop,
            cols_to_null=cols_to_null,
            run_id=run_id,
        )
    else:
        print(f"Schema contract passed for {target_table} (no schema drift).")

    return rows
