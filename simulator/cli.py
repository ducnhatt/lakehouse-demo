"""Thin CLI shell over the same SimulationEngine used by the FastAPI server."""

from __future__ import annotations

import argparse
import json
import sys
import time

from simulator.engine import PRESETS, BatchConfig, PeriodicConfig, SimulationEngine


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Odoo Lakehouse Update Simulator CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("health", help="Check Postgres and Odoo connectivity")

    p_once = sub.add_parser("once", help="Run a single controlled batch")
    p_once.add_argument("--orders", type=int, default=3)
    p_once.add_argument("--order-updates", type=int, default=1)
    p_once.add_argument("--partners", type=int, default=1)
    p_once.add_argument("--partner-updates", type=int, default=1)
    p_once.add_argument("--products", type=int, default=0)
    p_once.add_argument("--product-updates", type=int, default=1)
    p_once.add_argument("--variant-updates", type=int, default=0)
    p_once.add_argument("--test-inserts", type=int, default=0)
    p_once.add_argument("--dirty", action="store_true")
    p_once.add_argument("--late-minutes", type=int, default=0)
    p_once.add_argument("--cancel-ratio", type=float, default=0.0)

    p_periodic = sub.add_parser("periodic", help="Run periodic batches until Ctrl+C or --max-ticks")
    p_periodic.add_argument("--interval", type=float, default=15.0)
    p_periodic.add_argument("--max-ticks", type=int, default=None)
    p_periodic.add_argument("--orders", type=int, default=2)
    p_periodic.add_argument("--order-updates", type=int, default=1)
    p_periodic.add_argument("--partners", type=int, default=1)
    p_periodic.add_argument("--partner-updates", type=int, default=1)
    p_periodic.add_argument("--dirty", action="store_true")
    p_periodic.add_argument("--cancel-ratio", type=float, default=0.0)

    p_preset = sub.add_parser("preset", help="Run a built-in showcase preset")
    p_preset.add_argument("name", choices=sorted(PRESETS.keys()))

    sub.add_parser("revert-all", help="Revert all active simulator schema mutations")

    args = parser.parse_args(argv)
    engine = SimulationEngine()

    if args.command == "health":
        print(json.dumps({"postgres": engine.db.health_check(), "odoo": engine.odoo.health_check()}, indent=2))
        return 0

    if args.command == "once":
        cfg = BatchConfig(
            sale_order_inserts=args.orders,
            sale_order_updates=args.order_updates,
            res_partner_inserts=args.partners,
            res_partner_updates=args.partner_updates,
            product_template_inserts=args.products,
            product_template_updates=args.product_updates,
            product_product_updates=args.variant_updates,
            test_inserts=args.test_inserts,
            dirty_data=args.dirty,
            late_arrival_minutes=args.late_minutes,
            cancel_order_ratio=args.cancel_ratio,
        )
        print(json.dumps(engine.run_once(cfg, source="cli"), indent=2))
        return 0

    if args.command == "periodic":
        pcfg = PeriodicConfig(
            interval_seconds=args.interval,
            max_ticks=args.max_ticks,
            batch=BatchConfig(
                sale_order_inserts=args.orders,
                sale_order_updates=args.order_updates,
                res_partner_inserts=args.partners,
                res_partner_updates=args.partner_updates,
                dirty_data=args.dirty,
                cancel_order_ratio=args.cancel_ratio,
            ),
        )
        engine.start_periodic(pcfg)
        try:
            while engine.get_periodic_status()["state"] != "idle":
                time.sleep(1.0)
        except KeyboardInterrupt:
            engine.stop_periodic()
        return 0

    if args.command == "preset":
        print(json.dumps(engine.run_preset(args.name), indent=2))
        return 0

    if args.command == "revert-all":
        print(json.dumps(engine.db.revert_all(), indent=2))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
