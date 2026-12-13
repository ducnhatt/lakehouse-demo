from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

from simulator.config import SimulatorSettings
from simulator.db_client import PostgresClient
from simulator.odoo_client import OdooClient


class BatchConfig(BaseModel):
    sale_order_inserts: int = Field(default=3, ge=0, le=5000000)
    sale_order_updates: int = Field(default=2, ge=0, le=5000000)
    min_order_lines: int = Field(default=1, ge=1, le=200000)
    max_order_lines: int = Field(default=3, ge=1, le=200000)
    confirm_order_ratio: float = Field(default=0.4, ge=0.0, le=1.0)
    cancel_order_ratio: float = Field(default=0.0, ge=0.0, le=1.0)
    res_partner_inserts: int = Field(default=1, ge=0, le=500000)
    res_partner_updates: int = Field(default=1, ge=0, le=500000)
    product_template_inserts: int = Field(default=0, ge=0, le=500000)
    product_template_updates: int = Field(default=1, ge=0, le=500000)
    product_product_updates: int = Field(default=1, ge=0, le=500000)
    test_inserts: int = Field(default=0, ge=0, le=500)
    test_updates: int = Field(default=0, ge=0, le=500)
    dirty_data: bool = False
    late_arrival_minutes: int = Field(default=0, ge=0, le=10080)


class PeriodicConfig(BaseModel):
    interval_seconds: float = Field(default=15.0, ge=2.0, le=3600.0)
    max_ticks: int | None = Field(default=None, ge=1, le=100000)
    batch: BatchConfig = Field(default_factory=BatchConfig)


PRESETS: dict[str, dict[str, Any]] = {
    "steady_traffic": {
        "id": "steady_traffic",
        "name": "Steady Business Traffic",
        "kind": "periodic",
        "badge": "Periodic",
        "description": "Continuous realistic orders, customer updates, and price changes every 15s.",
        "config": PeriodicConfig(
            interval_seconds=15.0,
            max_ticks=None,
            batch=BatchConfig(
                sale_order_inserts=2,
                sale_order_updates=1,
                res_partner_inserts=1,
                res_partner_updates=1,
                product_template_inserts=0,
                product_template_updates=1,
                product_product_updates=1,
            ),
        ).model_dump(),
    },
    "volume_spike": {
        "id": "volume_spike",
        "name": "Volume Spike Burst",
        "kind": "single",
        "badge": "Observability",
        "description": "Single burst of 20 orders (2-4 lines), 5 partners, 3 products & updates to showcase batch metrics.",
        "config": BatchConfig(
            sale_order_inserts=20,
            sale_order_updates=6,
            min_order_lines=2,
            max_order_lines=4,
            confirm_order_ratio=0.6,
            cancel_order_ratio=0.2,
            res_partner_inserts=5,
            res_partner_updates=5,
            product_template_inserts=3,
            product_template_updates=4,
            product_product_updates=3,
        ).model_dump(),
    },
    "silver_cleansing": {
        "id": "silver_cleansing",
        "name": "Dirty Strings (Silver Cleansing)",
        "kind": "single",
        "badge": "Silver",
        "description": "Inserts & updates with messy spaces/trailing underscores to showcase Silver regex normalization.",
        "config": BatchConfig(
            sale_order_inserts=4,
            sale_order_updates=3,
            res_partner_inserts=3,
            res_partner_updates=3,
            product_template_inserts=2,
            product_template_updates=2,
            product_product_updates=2,
            test_inserts=2,
            dirty_data=True,
        ).model_dump(),
    },
    "late_arrival_window": {
        "id": "late_arrival_window",
        "name": "Late-Arriving Updates (-90m)",
        "kind": "single",
        "badge": "Lookback",
        "description": "Creates & updates records backdated 90 minutes to test lookback windows (1h/2h/4h) & Silver merge dedup.",
        "config": BatchConfig(
            sale_order_inserts=3,
            sale_order_updates=2,
            res_partner_inserts=2,
            res_partner_updates=3,
            product_template_inserts=0,
            product_template_updates=1,
            product_product_updates=3,
            late_arrival_minutes=90,
        ).model_dump(),
    },
    "schema_evolve": {
        "id": "schema_evolve",
        "name": "Safe Schema Evolution (+col)",
        "kind": "schema_add",
        "badge": "Bronze Evolve",
        "description": "Adds nullable sim_loyalty_tier to sale_order & populates rows -> triggers Iceberg ALTER TABLE + Discord WARNING.",
        "config": {
            "table": "sale_order",
            "column_name": "sim_loyalty_tier",
            "sql_type": "VARCHAR(64)",
            "populate_rows": 10,
            "sample_value": "platinum",
        },
    },
    "schema_break_quarantine": {
        "id": "schema_break_quarantine",
        "name": "Breaking Drift -> Quarantine",
        "kind": "schema_alter",
        "badge": "Quarantine",
        "description": "Alters public.test.amount from NUMERIC to TEXT -> triggers Bronze freeze, dead-letter quarantine & Discord CRITICAL.",
        "config": {
            "table": "test",
            "column_name": "amount",
            "new_sql_type": "TEXT",
            "force_core_column": False,
            "touch_rows": 5,
        },
    },
}


class SimulationEngine:
    """Coordinates manual bursts, periodic background streams, schema mutations, and live logs."""

    def __init__(self, settings: SimulatorSettings | None = None) -> None:
        self.settings = settings or SimulatorSettings()
        self.db = PostgresClient(self.settings)
        self.odoo = OdooClient(self.settings)

        self._state_lock = threading.Lock()
        self._logs: deque[dict[str, Any]] = deque(maxlen=250)
        self._counters: dict[str, int] = {
            "runs_completed": 0,
            "rows_inserted": 0,
            "rows_updated": 0,
            "rows_backdated": 0,
            "schema_mutations": 0,
            "errors": 0,
        }

        # Periodic runner state
        self._periodic_state: str = "idle"  # idle | running | paused
        self._periodic_config: PeriodicConfig | None = None
        self._periodic_ticks: int = 0
        self._periodic_started_at: str | None = None
        self._next_tick_at: str | None = None
        self._last_run: dict[str, Any] | None = None
        self._stop_event = threading.Event()
        self._pause_event = threading.Event()
        self._thread: threading.Thread | None = None

        self.log("info", "Simulator engine initialized.")

    def log(self, level: str, message: str, details: dict[str, Any] | None = None) -> None:
        entry = {
            "ts": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "level": level,
            "message": message,
            "details": details or {},
        }
        with self._state_lock:
            self._logs.appendleft(entry)

    def get_logs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._state_lock:
            return list(self._logs)[:limit]

    def clear_logs(self) -> None:
        with self._state_lock:
            self._logs.clear()

    def run_once(self, cfg: BatchConfig, source: str = "manual") -> dict[str, Any]:
        run_id = uuid.uuid4().hex[:8]
        started = time.perf_counter()
        started_utc = datetime.now(timezone.utc)
        touched: dict[str, list[int]] = {}
        inserted_by_table: dict[str, int] = {}
        updated_by_table: dict[str, int] = {}
        errors: list[str] = []

        def _record_touch(tbl: str, ids: list[int], kind: str) -> None:
            if not ids:
                return
            touched.setdefault(tbl, []).extend(ids)
            if kind == "insert":
                inserted_by_table[tbl] = inserted_by_table.get(tbl, 0) + len(ids)
            else:
                updated_by_table[tbl] = updated_by_table.get(tbl, 0) + len(ids)

        # Odoo channel operations
        odoo_ops = [
            ("res_partner", "insert", lambda: self.odoo.insert_partners(cfg.res_partner_inserts, cfg.dirty_data)),
            ("res_partner", "update", lambda: self.odoo.update_partners(cfg.res_partner_updates, cfg.dirty_data)),
            (
                "product_template",
                "insert",
                lambda: self.odoo.insert_product_templates(cfg.product_template_inserts, cfg.dirty_data),
            ),
            (
                "product_template",
                "update",
                lambda: self.odoo.update_product_templates(cfg.product_template_updates, cfg.dirty_data),
            ),
            (
                "product_product",
                "update",
                lambda: self.odoo.update_product_variants(cfg.product_product_updates, cfg.dirty_data),
            ),
            (
                "sale_order",
                "update",
                lambda: self.odoo.update_sales_orders(
                    cfg.sale_order_updates, cfg.dirty_data, cfg.cancel_order_ratio,
                    cfg.confirm_order_ratio,
                ),
            ),
        ]

        for tbl, kind, fn in odoo_ops:
            try:
                ids = fn()
                _record_touch(tbl, ids, kind)
            except Exception as exc:
                errors.append(f"{tbl}.{kind}: {exc}")

        if cfg.sale_order_inserts > 0:
            try:
                res = self.odoo.insert_sales_orders(
                    count=cfg.sale_order_inserts,
                    min_lines=cfg.min_order_lines,
                    max_lines=cfg.max_order_lines,
                    dirty_data=cfg.dirty_data,
                )
                _record_touch("sale_order", res["sale_order"], "insert")
                _record_touch("sale_order_line", res["sale_order_line"], "insert")
            except Exception as exc:
                errors.append(f"sale_order.insert: {exc}")

        # Postgres test-table operations
        if cfg.test_inserts > 0:
            try:
                _record_touch("test", self.db.insert_test_rows(cfg.test_inserts, cfg.dirty_data), "insert")
            except Exception as exc:
                errors.append(f"test.insert: {exc}")

        if cfg.test_updates > 0:
            try:
                _record_touch("test", self.db.update_test_rows(cfg.test_updates, cfg.dirty_data), "update")
            except Exception as exc:
                errors.append(f"test.update: {exc}")

        # Optional late-arrival write_date shift on all touched rows
        backdated_total = 0
        backdate_details: list[dict[str, Any]] = []
        if cfg.late_arrival_minutes > 0 and touched:
            for tbl, ids in touched.items():
                try:
                    bd = self.db.backdate_rows(
                        table=tbl,
                        offset_minutes=cfg.late_arrival_minutes,
                        row_ids=list(set(ids)),
                    )
                    backdated_total += bd["updated_count"]
                    backdate_details.append(bd)
                except Exception as exc:
                    errors.append(f"{tbl}.backdate: {exc}")

        total_inserted = sum(inserted_by_table.values())
        total_updated = sum(updated_by_table.values())
        duration_s = round(time.perf_counter() - started, 3)

        summary = {
            "run_id": run_id,
            "source": source,
            "started_at": started_utc.isoformat().replace("+00:00", "Z"),
            "duration_seconds": duration_s,
            "inserted_total": total_inserted,
            "updated_total": total_updated,
            "inserted_by_table": inserted_by_table,
            "updated_by_table": updated_by_table,
            "dirty_data": cfg.dirty_data,
            "late_arrival_minutes": cfg.late_arrival_minutes,
            "backdated_total": backdated_total,
            "backdate_details": backdate_details,
            "errors": errors,
        }

        with self._state_lock:
            self._counters["runs_completed"] += 1
            self._counters["rows_inserted"] += total_inserted
            self._counters["rows_updated"] += total_updated
            self._counters["rows_backdated"] += backdated_total
            self._counters["errors"] += len(errors)
            self._last_run = summary

        level = "warning" if errors else "success"
        msg = (
            f"[{source} #{run_id}] +{total_inserted} inserted, ~{total_updated} updated"
            + (f", -{cfg.late_arrival_minutes}m backdated ({backdated_total})" if backdated_total else "")
            + (" (dirty)" if cfg.dirty_data else "")
            + f" in {duration_s}s"
        )
        if errors:
            msg += f" | {len(errors)} error(s)"
        self.log(level, msg, summary)
        return summary

    def start_periodic(self, cfg: PeriodicConfig) -> dict[str, Any]:
        self.stop_periodic()
        with self._state_lock:
            self._periodic_config = cfg
            self._periodic_ticks = 0
            self._periodic_state = "running"
            self._periodic_started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            self._next_tick_at = None
            self._stop_event.clear()
            self._pause_event.clear()
            self._thread = threading.Thread(
                target=self._periodic_loop,
                args=(cfg,),
                name="simulator-periodic",
                daemon=True,
            )
            self._thread.start()
        self.log(
            "info",
            f"Periodic stream started (every {cfg.interval_seconds}s"
            + (f", max {cfg.max_ticks} ticks)" if cfg.max_ticks else ", unlimited)"),
        )
        return self.get_periodic_status()

    def pause_periodic(self) -> dict[str, Any]:
        with self._state_lock:
            if self._periodic_state == "running":
                self._pause_event.set()
                self._periodic_state = "paused"
                self._next_tick_at = None
                self.log("info", "Periodic stream paused.")
        return self.get_periodic_status()

    def resume_periodic(self) -> dict[str, Any]:
        with self._state_lock:
            if self._periodic_state == "paused":
                self._pause_event.clear()
                self._periodic_state = "running"
                self.log("info", "Periodic stream resumed.")
        return self.get_periodic_status()

    def stop_periodic(self) -> dict[str, Any]:
        thread_to_join: threading.Thread | None = None
        with self._state_lock:
            if self._periodic_state != "idle":
                self._stop_event.set()
                self._pause_event.clear()
                thread_to_join = self._thread
        if thread_to_join and thread_to_join.is_alive():
            thread_to_join.join(timeout=5.0)
        with self._state_lock:
            was_active = self._periodic_state != "idle"
            self._periodic_state = "idle"
            self._next_tick_at = None
            self._thread = None
        if was_active:
            self.log("info", "Periodic stream stopped.")
        return self.get_periodic_status()

    def _periodic_loop(self, cfg: PeriodicConfig) -> None:
        while not self._stop_event.is_set():
            if self._pause_event.is_set():
                self._stop_event.wait(0.5)
                continue

            self.run_once(cfg.batch, source="periodic")

            with self._state_lock:
                self._periodic_ticks += 1
                ticks = self._periodic_ticks

            if cfg.max_ticks is not None and ticks >= cfg.max_ticks:
                with self._state_lock:
                    self._periodic_state = "idle"
                    self._next_tick_at = None
                self.log("info", f"Periodic stream finished all {cfg.max_ticks} tick(s).")
                return

            next_ts = datetime.now(timezone.utc).timestamp() + cfg.interval_seconds
            with self._state_lock:
                self._next_tick_at = (
                    datetime.fromtimestamp(next_ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")
                )

            # Wait in small increments so pause/stop respond immediately
            deadline = time.monotonic() + cfg.interval_seconds
            while not self._stop_event.is_set():
                if self._pause_event.is_set():
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._stop_event.wait(min(0.5, remaining))

    def get_periodic_status(self) -> dict[str, Any]:
        with self._state_lock:
            return {
                "state": self._periodic_state,
                "ticks_completed": self._periodic_ticks,
                "started_at": self._periodic_started_at,
                "next_tick_at": self._next_tick_at,
                "config": self._periodic_config.model_dump() if self._periodic_config else None,
            }

    def run_preset(self, preset_id: str) -> dict[str, Any]:
        preset = PRESETS.get(preset_id)
        if not preset:
            raise ValueError(f"Unknown preset '{preset_id}'.")

        kind = preset["kind"]
        cfg = preset["config"]
        if kind == "single":
            return {"preset": preset_id, "result": self.run_once(BatchConfig(**cfg), source=f"preset:{preset_id}")}
        if kind == "periodic":
            return {"preset": preset_id, "result": self.start_periodic(PeriodicConfig(**cfg))}
        if kind == "schema_add":
            res = self.db.add_column(**cfg)
            with self._state_lock:
                self._counters["schema_mutations"] += 1
            self.log("warning", f"[preset:{preset_id}] Added column {res['table']}.{res['column']} ({res['pg_type']})", res)
            return {"preset": preset_id, "result": res}
        if kind == "schema_alter":
            res = self.db.alter_column_type(**cfg)
            with self._state_lock:
                self._counters["schema_mutations"] += 1
            self.log(
                "warning",
                f"[preset:{preset_id}] Altered {res['table']}.{res['column']} {res['previous_type']} -> {res['new_type']}",
                res,
            )
            return {"preset": preset_id, "result": res}
        raise ValueError(f"Unsupported preset kind '{kind}'.")

    def get_full_status(self) -> dict[str, Any]:
        pg_health = self.db.health_check()
        odoo_health = self.odoo.health_check()
        table_stats = self.db.get_table_stats() if pg_health["ok"] else []
        active_mutations = self.db.list_mutations(include_reverted=False) if pg_health["ok"] else []
        with self._state_lock:
            counters = dict(self._counters)
            last_run = self._last_run
        return {
            "connections": {"postgres": pg_health, "odoo": odoo_health},
            "periodic": self.get_periodic_status(),
            "counters": counters,
            "last_run": last_run,
            "tables": table_stats,
            "active_mutations": active_mutations,
        }
