import argparse
import sys

from common.bronze import run_bronze_job
from common.schema_contract import SCHEMA_CONTRACT_EXIT_CODE, SchemaContractViolation


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generic hourly Bronze Spark runner.")
    parser.add_argument("--source-table", required=True, help="e.g. public.sale_order")
    parser.add_argument("--target-table", required=True, help="e.g. iceberg.bronze.sale_order")
    parser.add_argument("--start-hour", required=True, help="ISO-8601 hour start timestamp.")
    parser.add_argument("--run-id", required=True, help="Airflow DAG run identifier.")
    parser.add_argument("--lookback-hours", type=int, default=1)
    parser.add_argument("--app-name", default=None)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    app_name = args.app_name or f"load-odoo-{args.source_table.split('.')[-1]}"
    try:
        run_bronze_job(
            app_name=app_name,
            source_table=args.source_table,
            target_table=args.target_table,
            start_hour=args.start_hour,
            run_id=args.run_id,
            lookback_hours=args.lookback_hours,
        )
    except SchemaContractViolation as exc:
        print(f"ERROR: {exc}", file=sys.stderr, flush=True)
        sys.exit(SCHEMA_CONTRACT_EXIT_CODE)


if __name__ == "__main__":
    main()