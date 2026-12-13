from __future__ import annotations

import json
import random
import re
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2 import sql

from simulator.config import MANAGED_TABLES, SimulatorSettings

IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")

ALLOWED_SQL_TYPES: dict[str, str] = {
    "VARCHAR(64)": "character varying(64)",
    "VARCHAR(255)": "character varying(255)",
    "TEXT": "text",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "NUMERIC(10,2)": "numeric(10,2)",
    "DOUBLE PRECISION": "double precision",
    "BOOLEAN": "boolean",
    "TIMESTAMP": "timestamp without time zone",
}

LEDGER_TABLE = "_simulator_schema_ledger"


def _validate_table(table: str) -> str:
    if table not in MANAGED_TABLES:
        raise ValueError(
            f"Table '{table}' is not managed. Allowed: {sorted(MANAGED_TABLES.keys())}"
        )
    return table


def _validate_identifier(name: str, label: str = "column") -> str:
    if not IDENT_RE.match(name):
        raise ValueError(
            f"Invalid {label} name '{name}'. Use letters, digits, underscores; start with letter or underscore."
        )
    return name


def _resolve_sql_type(sql_type: str) -> str:
    normalized = sql_type.strip().upper()
    if normalized in ALLOWED_SQL_TYPES:
        return ALLOWED_SQL_TYPES[normalized]
    # Allow canonical pg types as well
    for canonical in ALLOWED_SQL_TYPES.values():
        if sql_type.strip().lower() == canonical:
            return canonical
    raise ValueError(
        f"Unsupported SQL type '{sql_type}'. Allowed: {', '.join(ALLOWED_SQL_TYPES.keys())}"
    )


class PostgresClient:
    """Direct PostgreSQL channel for stats, schema mutations/reverts, late arrivals, and test-table CRUD."""

    def __init__(self, settings: SimulatorSettings) -> None:
        self.settings = settings
        self._ensure_test_table()

    def _ensure_test_table(self) -> None:
        """Create the simulator-only PostgreSQL test table when the Odoo DB is first initialized."""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS public.test (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    amount NUMERIC(10, 2) NOT NULL,
                    state VARCHAR(32) NOT NULL,
                    create_date TIMESTAMP NOT NULL,
                    write_date TIMESTAMP NOT NULL
                )
                """
            )

    @contextmanager
    def _connect(self):
        conn = psycopg2.connect(
            host=self.settings.pg_host,
            port=self.settings.pg_port,
            dbname=self.settings.pg_db,
            user=self.settings.pg_user,
            password=self.settings.pg_password,
            connect_timeout=5,
        )
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def health_check(self) -> dict[str, Any]:
        try:
            with self._connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT current_database(), current_user, now() AT TIME ZONE 'UTC'")
                db_name, user, utc_now = cur.fetchone()
            return {
                "ok": True,
                "database": db_name,
                "user": user,
                "host": f"{self.settings.pg_host}:{self.settings.pg_port}",
                "utc_now": utc_now.isoformat() + "Z",
            }
        except Exception as exc:
            return {
                "ok": False,
                "host": f"{self.settings.pg_host}:{self.settings.pg_port}",
                "error": str(exc),
            }

    def ensure_ledger(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS public.{LEDGER_TABLE} (
                    id SERIAL PRIMARY KEY,
                    created_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
                    table_name VARCHAR(64) NOT NULL,
                    column_name VARCHAR(64) NOT NULL,
                    action VARCHAR(32) NOT NULL,
                    previous_type TEXT,
                    new_type TEXT,
                    previous_nullable BOOLEAN,
                    reverted BOOLEAN NOT NULL DEFAULT FALSE,
                    reverted_at TIMESTAMP,
                    notes TEXT
                )
                """
            )

    def get_table_stats(self) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        with self._connect() as conn, conn.cursor() as cur:
            for name, meta in MANAGED_TABLES.items():
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_schema = 'public' AND table_name = %s
                    )
                    """,
                    (name,),
                )
                exists = cur.fetchone()[0]
                if not exists:
                    results.append(
                        {
                            "table": name,
                            "exists": False,
                            "channel": meta.channel,
                            "lookback_hours": meta.lookback_hours,
                            "description": meta.description,
                            "row_count": 0,
                            "modified_last_1h": 0,
                            "latest_write_date": None,
                        }
                    )
                    continue

                tbl = sql.Identifier("public", name)
                cur.execute(
                    sql.SQL(
                        """
                        SELECT
                            COUNT(*)::bigint,
                            COUNT(*) FILTER (
                                WHERE write_date >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 hour'
                            )::bigint,
                            MAX(write_date)
                        FROM {}
                        """
                    ).format(tbl)
                )
                row_count, mod_1h, latest_wd = cur.fetchone()
                results.append(
                    {
                        "table": name,
                        "exists": True,
                        "channel": meta.channel,
                        "lookback_hours": meta.lookback_hours,
                        "description": meta.description,
                        "row_count": int(row_count),
                        "modified_last_1h": int(mod_1h),
                        "latest_write_date": latest_wd.isoformat() + "Z" if latest_wd else None,
                    }
                )
        return results

    def load_contract(self, table: str) -> dict[str, Any] | None:
        contract_path = Path(self.settings.contracts_dir) / f"{table}.json"
        if not contract_path.exists():
            return None
        with contract_path.open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def inspect_table_schema(self, table: str) -> dict[str, Any]:
        table = _validate_table(table)
        contract = self.load_contract(table)
        pinned = (contract or {}).get("pinned_columns", {})
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    a.attname AS column_name,
                    pg_catalog.format_type(a.atttypid, a.atttypmod) AS pg_type,
                    NOT a.attnotnull AS is_nullable,
                    a.attnum AS ordinal
                FROM pg_catalog.pg_attribute a
                JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = %s
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum
                """,
                (table,),
            )
            columns = [
                {
                    "name": col_name,
                    "pg_type": pg_type,
                    "nullable": bool(is_nullable),
                    "is_pinned": col_name in pinned,
                    "pinned_spark_type": pinned.get(col_name),
                    "is_simulator_col": col_name.startswith("sim_"),
                }
                for col_name, pg_type, is_nullable, _ in cur.fetchall()
            ]
        return {
            "table": table,
            "contract": contract,
            "columns": columns,
            "allowed_types": list(ALLOWED_SQL_TYPES.keys()),
        }

    def list_mutations(self, include_reverted: bool = False) -> list[dict[str, Any]]:
        self.ensure_ledger()
        with self._connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            where = "" if include_reverted else "WHERE NOT reverted"
            cur.execute(
                f"""
                SELECT id, created_at, table_name, column_name, action,
                       previous_type, new_type, previous_nullable,
                       reverted, reverted_at, notes
                FROM public.{LEDGER_TABLE}
                {where}
                ORDER BY id DESC
                LIMIT 100
                """
            )
            rows = cur.fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["created_at"] = item["created_at"].isoformat() + "Z" if item["created_at"] else None
            item["reverted_at"] = item["reverted_at"].isoformat() + "Z" if item["reverted_at"] else None
            out.append(item)
        return out

    def _get_column_info(self, cur, table: str, column: str) -> dict[str, Any] | None:
        cur.execute(
            """
            SELECT
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS pg_type,
                NOT a.attnotnull AS is_nullable
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relname = %s
              AND a.attname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
            """,
            (table, column),
        )
        row = cur.fetchone()
        if not row:
            return None
        if isinstance(row, dict):
            return {"pg_type": row["pg_type"], "nullable": bool(row["is_nullable"])}
        return {"pg_type": row[0], "nullable": bool(row[1])}

    def add_column(
        self,
        table: str,
        column_name: str,
        sql_type: str,
        populate_rows: int = 10,
        sample_value: str | None = None,
    ) -> dict[str, Any]:
        table = _validate_table(table)
        column_name = _validate_identifier(column_name, "column")
        resolved_type = _resolve_sql_type(sql_type)
        self.ensure_ledger()

        with self._connect() as conn, conn.cursor() as cur:
            existing = self._get_column_info(cur, table, column_name)
            if existing is not None:
                raise ValueError(f"Column '{column_name}' already exists on '{table}' ({existing['pg_type']}).")

            cur.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN {} " + resolved_type).format(
                    sql.Identifier("public", table),
                    sql.Identifier(column_name),
                )
            )

            populated = 0
            if populate_rows > 0:
                val = self._sample_value_for_type(resolved_type, sample_value)
                cur.execute(
                    sql.SQL(
                        """
                        WITH target AS (
                            SELECT id FROM {}
                            ORDER BY write_date DESC NULLS LAST, id DESC
                            LIMIT %s
                        )
                        UPDATE {} t
                        SET {} = %s,
                            write_date = (NOW() AT TIME ZONE 'UTC')
                        FROM target
                        WHERE t.id = target.id
                        """
                    ).format(
                        sql.Identifier("public", table),
                        sql.Identifier("public", table),
                        sql.Identifier(column_name),
                    ),
                    (populate_rows, val),
                )
                populated = cur.rowcount

            cur.execute(
                f"""
                INSERT INTO public.{LEDGER_TABLE}
                    (table_name, column_name, action, new_type, notes)
                VALUES (%s, %s, 'add_column', %s, %s)
                RETURNING id
                """,
                (table, column_name, resolved_type, f"Populated {populated} row(s)"),
            )
            ledger_id = cur.fetchone()[0]

        return {
            "ledger_id": ledger_id,
            "action": "add_column",
            "table": table,
            "column": column_name,
            "pg_type": resolved_type,
            "populated_rows": populated,
        }

    def alter_column_type(
        self,
        table: str,
        column_name: str,
        new_sql_type: str,
        force_core_column: bool = False,
        touch_rows: int = 5,
    ) -> dict[str, Any]:
        table = _validate_table(table)
        column_name = _validate_identifier(column_name, "column")
        resolved_type = _resolve_sql_type(new_sql_type)

        if column_name in {"id", "write_date", "create_date"}:
            raise ValueError(f"Refusing to alter protected key/timestamp column '{column_name}'.")
        if table != "test" and not column_name.startswith("sim_") and not force_core_column:
            raise ValueError(
                f"'{table}.{column_name}' is a core Odoo column. Altering it can disrupt Odoo's web UI. "
                "Target a 'sim_*' column, use table 'test', or enable force_core_column to override."
            )

        self.ensure_ledger()
        with self._connect() as conn, conn.cursor() as cur:
            existing = self._get_column_info(cur, table, column_name)
            if existing is None:
                raise ValueError(f"Column '{column_name}' does not exist on '{table}'.")
            if existing["pg_type"].lower() == resolved_type.lower():
                raise ValueError(f"Column '{column_name}' is already '{existing['pg_type']}'.")

            using_expr = self._using_cast_expression(column_name, resolved_type)
            cur.execute(
                sql.SQL("ALTER TABLE {} ALTER COLUMN {} TYPE " + resolved_type + " USING " + using_expr).format(
                    sql.Identifier("public", table),
                    sql.Identifier(column_name),
                )
            )

            touched = 0
            if touch_rows > 0:
                cur.execute(
                    sql.SQL(
                        """
                        WITH target AS (
                            SELECT id FROM {}
                            ORDER BY write_date DESC NULLS LAST, id DESC
                            LIMIT %s
                        )
                        UPDATE {} t
                        SET write_date = (NOW() AT TIME ZONE 'UTC')
                        FROM target
                        WHERE t.id = target.id
                        """
                    ).format(sql.Identifier("public", table), sql.Identifier("public", table)),
                    (touch_rows,),
                )
                touched = cur.rowcount

            cur.execute(
                f"""
                INSERT INTO public.{LEDGER_TABLE}
                    (table_name, column_name, action, previous_type, new_type, previous_nullable, notes)
                VALUES (%s, %s, 'alter_type', %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    table,
                    column_name,
                    existing["pg_type"],
                    resolved_type,
                    existing["nullable"],
                    f"Touched {touched} row(s) write_date for next Bronze batch",
                ),
            )
            ledger_id = cur.fetchone()[0]

        return {
            "ledger_id": ledger_id,
            "action": "alter_type",
            "table": table,
            "column": column_name,
            "previous_type": existing["pg_type"],
            "new_type": resolved_type,
            "touched_rows": touched,
        }

    def drop_column(
        self,
        table: str,
        column_name: str,
        force_core_column: bool = False,
        touch_rows: int = 5,
    ) -> dict[str, Any]:
        table = _validate_table(table)
        column_name = _validate_identifier(column_name, "column")

        if column_name in {"id", "write_date", "create_date"}:
            raise ValueError(f"Refusing to drop protected key/timestamp column '{column_name}'.")
        if table != "test" and not column_name.startswith("sim_") and not force_core_column:
            raise ValueError(
                f"'{table}.{column_name}' is a core Odoo column. Dropping it can break Odoo's web UI. "
                "Target a 'sim_*' column, use table 'test', or enable force_core_column to override."
            )

        self.ensure_ledger()
        with self._connect() as conn, conn.cursor() as cur:
            existing = self._get_column_info(cur, table, column_name)
            if existing is None:
                raise ValueError(f"Column '{column_name}' does not exist on '{table}'.")

            cur.execute(
                sql.SQL("ALTER TABLE {} DROP COLUMN {}").format(
                    sql.Identifier("public", table),
                    sql.Identifier(column_name),
                )
            )

            touched = 0
            if touch_rows > 0:
                cur.execute(
                    sql.SQL(
                        """
                        WITH target AS (
                            SELECT id FROM {}
                            ORDER BY write_date DESC NULLS LAST, id DESC
                            LIMIT %s
                        )
                        UPDATE {} t
                        SET write_date = (NOW() AT TIME ZONE 'UTC')
                        FROM target
                        WHERE t.id = target.id
                        """
                    ).format(sql.Identifier("public", table), sql.Identifier("public", table)),
                    (touch_rows,),
                )
                touched = cur.rowcount

            cur.execute(
                f"""
                INSERT INTO public.{LEDGER_TABLE}
                    (table_name, column_name, action, previous_type, previous_nullable, notes)
                VALUES (%s, %s, 'drop_column', %s, %s, %s)
                RETURNING id
                """,
                (
                    table,
                    column_name,
                    existing["pg_type"],
                    existing["nullable"],
                    f"Touched {touched} row(s) write_date",
                ),
            )
            ledger_id = cur.fetchone()[0]

        return {
            "ledger_id": ledger_id,
            "action": "drop_column",
            "table": table,
            "column": column_name,
            "previous_type": existing["pg_type"],
            "touched_rows": touched,
        }

    def revert_mutation(self, ledger_id: int) -> dict[str, Any]:
        self.ensure_ledger()
        with self._connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                f"SELECT * FROM public.{LEDGER_TABLE} WHERE id = %s",
                (ledger_id,),
            )
            row = cur.fetchone()
            if not row:
                raise ValueError(f"Ledger entry #{ledger_id} not found.")
            if row["reverted"]:
                return {"ledger_id": ledger_id, "status": "already_reverted"}

            table = _validate_table(row["table_name"])
            col = _validate_identifier(row["column_name"])
            action = row["action"]
            existing = self._get_column_info(cur, table, col)

            if action == "add_column":
                if existing is not None:
                    cur.execute(
                        sql.SQL("ALTER TABLE {} DROP COLUMN {}").format(
                            sql.Identifier("public", table),
                            sql.Identifier(col),
                        )
                    )
            elif action == "alter_type":
                prev_type = row["previous_type"]
                if existing is not None and prev_type:
                    using_expr = self._using_cast_expression(col, prev_type)
                    cur.execute(
                        sql.SQL("ALTER TABLE {} ALTER COLUMN {} TYPE " + prev_type + " USING " + using_expr).format(
                            sql.Identifier("public", table),
                            sql.Identifier(col),
                        )
                    )
            elif action == "drop_column":
                prev_type = row["previous_type"] or "text"
                if existing is None:
                    cur.execute(
                        sql.SQL("ALTER TABLE {} ADD COLUMN {} " + prev_type).format(
                            sql.Identifier("public", table),
                            sql.Identifier(col),
                        )
                    )
            else:
                raise ValueError(f"Unknown ledger action '{action}'.")

            cur.execute(
                f"UPDATE public.{LEDGER_TABLE} SET reverted = TRUE, reverted_at = (NOW() AT TIME ZONE 'UTC') WHERE id = %s",
                (ledger_id,),
            )
        return {
            "ledger_id": ledger_id,
            "status": "reverted",
            "table": table,
            "column": col,
            "reverted_action": action,
        }

    def revert_all(self) -> list[dict[str, Any]]:
        active = self.list_mutations(include_reverted=False)
        results = []
        # active is already ordered by id DESC (reverse chronological)
        for item in active:
            results.append(self.revert_mutation(item["id"]))
        return results

    def backdate_rows(
        self,
        table: str,
        offset_minutes: int,
        row_ids: list[int] | None = None,
        count: int = 5,
    ) -> dict[str, Any]:
        table = _validate_table(table)
        if offset_minutes <= 0:
            raise ValueError("offset_minutes must be > 0.")

        target_utc = (datetime.now(timezone.utc) - timedelta(minutes=offset_minutes)).replace(tzinfo=None)
        with self._connect() as conn, conn.cursor() as cur:
            if row_ids:
                cur.execute(
                    sql.SQL("UPDATE {} SET write_date = %s WHERE id = ANY(%s) RETURNING id").format(
                        sql.Identifier("public", table)
                    ),
                    (target_utc, row_ids),
                )
            else:
                cur.execute(
                    sql.SQL(
                        """
                        WITH picked AS (
                            SELECT id FROM {}
                            ORDER BY write_date DESC NULLS LAST, id DESC
                            LIMIT %s
                        )
                        UPDATE {} t
                        SET write_date = %s
                        FROM picked
                        WHERE t.id = picked.id
                        RETURNING t.id
                        """
                    ).format(sql.Identifier("public", table), sql.Identifier("public", table)),
                    (count, target_utc),
                )
            updated_ids = [int(r[0]) for r in cur.fetchall()]

        lookback_h = MANAGED_TABLES[table].lookback_hours
        within_lookback = offset_minutes < (lookback_h + 1) * 60
        return {
            "table": table,
            "updated_count": len(updated_ids),
            "updated_ids": updated_ids,
            "offset_minutes": offset_minutes,
            "new_write_date_utc": target_utc.isoformat() + "Z",
            "table_lookback_hours": lookback_h,
            "expected_in_current_hour_window": within_lookback,
        }

    def insert_test_rows(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        inserted_ids: list[int] = []
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        states = ["draft", "sent", "sale", "done"]
        with self._connect() as conn, conn.cursor() as cur:
            for _ in range(count):
                tag = f"SIM-{random.randint(10000, 99999)}"
                name = f"  {tag}___  " if dirty_data else tag
                amount = round(random.uniform(50.0, 5000.0), 2)
                state = random.choice(states)
                cur.execute(
                    """
                    INSERT INTO public.test (name, amount, state, create_date, write_date)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (name, amount, state, now_utc, now_utc),
                )
                inserted_ids.append(int(cur.fetchone()[0]))
        return inserted_ids

    def update_test_rows(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
        updated_ids: list[int] = []
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT id, name FROM public.test ORDER BY random() LIMIT %s", (count,))
            picked = cur.fetchall()
            for row_id, current_name in picked:
                new_amount = round(random.uniform(25.0, 9999.0), 2)
                new_state = random.choice(["draft", "sent", "sale", "done"])
                new_name = f" {current_name.strip('_ ')}___ " if dirty_data else current_name
                cur.execute(
                    """
                    UPDATE public.test
                    SET name = %s, amount = %s, state = %s, write_date = %s
                    WHERE id = %s
                    """,
                    (new_name, new_amount, new_state, now_utc, row_id),
                )
                updated_ids.append(int(row_id))
        return updated_ids

    @staticmethod
    def _sample_value_for_type(pg_type: str, custom_value: str | None) -> Any:
        t = pg_type.lower()
        if "bool" in t:
            if custom_value is not None:
                return custom_value.strip().lower() in {"1", "true", "yes", "y"}
            return True
        if "int" in t:
            return int(custom_value) if custom_value not in (None, "") else random.randint(1, 100)
        if "numeric" in t or "double" in t or "real" in t:
            return float(custom_value) if custom_value not in (None, "") else round(random.uniform(1.0, 99.9), 2)
        if "timestamp" in t:
            return datetime.now(timezone.utc).replace(tzinfo=None)
        return custom_value if custom_value not in (None, "") else random.choice(["gold", "silver", "platinum"])

    @staticmethod
    def _using_cast_expression(col: str, target_type: str) -> str:
        quoted = f'"{col}"'
        t = target_type.lower()
        if "text" in t or "char" in t:
            return f"{quoted}::text"
        if "int" in t:
            return (
                f"CASE WHEN {quoted}::text ~ '^-?[0-9]+$' "
                f"THEN {quoted}::text::{target_type} ELSE NULL END"
            )
        if "numeric" in t or "double" in t or "real" in t:
            return (
                f"CASE WHEN {quoted}::text ~ '^-?[0-9]+(\\.[0-9]+)?$' "
                f"THEN {quoted}::text::{target_type} ELSE NULL END"
            )
        if "bool" in t:
            return f"CASE WHEN lower({quoted}::text) IN ('true','t','1','yes') THEN TRUE ELSE FALSE END"
        return f"NULL::{target_type}"
