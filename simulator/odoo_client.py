from __future__ import annotations

import os
import random
import threading
import time
import xmlrpc.client
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

from simulator.config import SimulatorSettings

# Số đơn tạo trong 1 lần gọi XML-RPC (giữ nhỏ để không vượt timeout 30s của transport).
ORDER_CREATE_CHUNK = 25
# Số lần thử lại 1 lô khi gặp lỗi tạm thời (serialization failure / concurrent update / deadlock).
CHUNK_RETRIES = 3
_TRANSIENT_MARKERS = ("could not serialize", "concurrent update", "deadlock detected", "lock timeout")


def _parallelism() -> int:
    """Số luồng gửi lô đơn song song tới Odoo (env SIM_PARALLELISM, mặc định 4)."""
    try:
        return max(1, int(os.environ.get("SIM_PARALLELISM", "4")))
    except ValueError:
        return 4


def _is_transient(exc: xmlrpc.client.Fault) -> bool:
    text = str(exc.faultString).lower()
    return any(m in text for m in _TRANSIENT_MARKERS)

CITIES = [
    "Hanoi",
    "Ho Chi Minh City",
    "Da Nang",
    "Singapore",
    "Tokyo",
    "Seoul",
    "London",
    "New York",
    "Sydney",
    "Berlin",
]


class _TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout: float = 15.0) -> None:
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


class OdooClient:
    """Thread-safe Odoo XML-RPC client for realistic transactional inserts & updates."""

    def __init__(self, settings: SimulatorSettings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._uid: int | None = None
        self._partner_cache: list[int] = []
        self._template_cache: list[int] = []
        self._variant_cache: dict[int, list[int]] = {}

    def _common(self) -> xmlrpc.client.ServerProxy:
        return xmlrpc.client.ServerProxy(
            f"{self.settings.odoo_url}/xmlrpc/2/common",
            transport=_TimeoutTransport(timeout=15.0),
            allow_none=True,
        )

    def _models(self) -> xmlrpc.client.ServerProxy:
        return xmlrpc.client.ServerProxy(
            f"{self.settings.odoo_url}/xmlrpc/2/object",
            transport=_TimeoutTransport(timeout=30.0),
            allow_none=True,
        )

    def update_credentials(
        self,
        url: str | None = None,
        db: str | None = None,
        user: str | None = None,
        password: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            if url:
                self.settings.odoo_url = url.rstrip("/")
            if db:
                self.settings.odoo_db = db
            if user:
                self.settings.odoo_user = user
            if password is not None:
                self.settings.odoo_password = password
            self._uid = None
            self._partner_cache.clear()
            self._template_cache.clear()
            self._variant_cache.clear()
        return self.health_check()

    def _ensure_uid(self) -> int:
        if self._uid:
            return self._uid
        uid = self._common().authenticate(
            self.settings.odoo_db,
            self.settings.odoo_user,
            self.settings.odoo_password,
            {},
        )
        if not uid:
            raise RuntimeError(
                f"Odoo authentication failed for user '{self.settings.odoo_user}' on DB '{self.settings.odoo_db}'."
            )
        self._uid = int(uid)
        return self._uid

    def health_check(self) -> dict[str, Any]:
        try:
            version = self._common().version()
            uid = self._ensure_uid()
            return {
                "ok": True,
                "url": self.settings.odoo_url,
                "database": self.settings.odoo_db,
                "user": self.settings.odoo_user,
                "uid": uid,
                "server_version": version.get("server_version"),
            }
        except Exception as exc:
            return {
                "ok": False,
                "url": self.settings.odoo_url,
                "database": self.settings.odoo_db,
                "user": self.settings.odoo_user,
                "error": str(exc),
            }

    def _exec(self, model: str, method: str, args: list[Any], kwargs: dict[str, Any] | None = None) -> Any:
        uid = self._ensure_uid()
        return self._models().execute_kw(
            self.settings.odoo_db,
            uid,
            self.settings.odoo_password,
            model,
            method,
            args,
            kwargs or {},
        )

    @staticmethod
    def _maybe_dirty(text: str, dirty: bool) -> str:
        if not dirty:
            return text
        suffix = random.choice(["___", "__", "_"])
        return f"  {text}{suffix}  "

    def _refresh_partners(self, as_of: datetime | None = None) -> list[int]:
        if not self._partner_cache or as_of is not None:
            domain: list[Any] = [("active", "=", True)]
            if as_of is not None:
                domain.append(("create_date", "<=", as_of.strftime("%Y-%m-%d %H:%M:%S")))
            ids = self._exec("res.partner", "search", [domain], {"limit": 500})
            self._partner_cache = list(ids)
        return self._partner_cache

    def _refresh_templates(self, as_of: datetime | None = None) -> list[int]:
        if not self._template_cache or as_of is not None:
            domain: list[Any] = [("active", "=", True), ("sale_ok", "=", True)]
            if as_of is not None:
                domain.append(("create_date", "<=", as_of.strftime("%Y-%m-%d %H:%M:%S")))
            ids = self._exec(
                "product.template",
                "search",
                [domain],
                {"limit": 500},
            )
            self._template_cache = list(ids)
        return self._template_cache

    def _get_variant_for_template(self, template_id: int, as_of: datetime | None = None) -> int:
        variants = self._variant_cache.get(template_id)
        if not variants or as_of is not None:
            domain: list[Any] = [("product_tmpl_id", "=", template_id)]
            if as_of is not None:
                domain.append(("create_date", "<=", as_of.strftime("%Y-%m-%d %H:%M:%S")))
            variants = self._exec(
                "product.product",
                "search",
                [domain],
            )
            if not variants:
                raise RuntimeError(f"Product template {template_id} has no product.product variants.")
            self._variant_cache[template_id] = list(variants)
        return random.choice(variants)

    def insert_partners(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        created: list[int] = []
        with self._lock:
            for _ in range(count):
                code = random.randint(10000, 99999)
                vals = {
                    "name": self._maybe_dirty(f"Sim Customer {code}", dirty_data),
                    "city": random.choice(CITIES),
                    "email": self._maybe_dirty(f"sim_{code}@lakehouse.demo", dirty_data),
                    "phone": self._maybe_dirty(f"+84-90{random.randint(1000000, 9999999)}", dirty_data),
                }
                partner_id = int(self._exec("res.partner", "create", [vals]))
                created.append(partner_id)
                self._partner_cache.append(partner_id)
        return created

    def update_partners(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        updated: list[int] = []
        with self._lock:
            pool = self._refresh_partners()
            if not pool:
                return []
            targets = random.sample(pool, k=min(count, len(pool)))
            for pid in targets:
                code = random.randint(10000, 99999)
                vals: dict[str, Any] = {
                    "city": random.choice(CITIES),
                    "email": self._maybe_dirty(f"updated_{pid}_{code}@lakehouse.demo", dirty_data),
                }
                if dirty_data:
                    vals["phone"] = self._maybe_dirty(f"+84-98{random.randint(1000000, 9999999)}", True)
                self._exec("res.partner", "write", [[pid], vals])
                updated.append(int(pid))
        return updated

    def insert_product_templates(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        created: list[int] = []
        with self._lock:
            for _ in range(count):
                code = random.randint(1000, 9999)
                vals = {
                    "name": self._maybe_dirty(f"Sim Product v{code}", dirty_data),
                    "list_price": round(random.uniform(15.0, 950.0), 2),
                    "type": "consu",
                    "sale_ok": True,
                    "default_code": self._maybe_dirty(f"SIM-SKU-{code}", dirty_data),
                }
                tmpl_id = int(self._exec("product.template", "create", [vals]))
                created.append(tmpl_id)
                self._template_cache.append(tmpl_id)
        return created

    def update_product_templates(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        updated: list[int] = []
        with self._lock:
            pool = self._refresh_templates()
            if not pool:
                return []
            targets = random.sample(pool, k=min(count, len(pool)))
            for tid in targets:
                vals: dict[str, Any] = {
                    "list_price": round(random.uniform(10.0, 1200.0), 2),
                }
                if dirty_data:
                    vals["default_code"] = self._maybe_dirty(f"SKU-{tid}-{random.randint(10,99)}", True)
                self._exec("product.template", "write", [[tid], vals])
                updated.append(int(tid))
        return updated

    def update_product_variants(self, count: int, dirty_data: bool = False) -> list[int]:
        if count <= 0:
            return []
        updated: list[int] = []
        with self._lock:
            variant_ids = self._exec("product.product", "search", [[("active", "=", True)]], {"limit": 500})
            if not variant_ids:
                return []
            targets = random.sample(list(variant_ids), k=min(count, len(variant_ids)))
            for vid in targets:
                code = f"VAR-{vid}-{random.randint(100, 999)}"
                vals = {
                    "default_code": self._maybe_dirty(code, dirty_data),
                    "barcode": f"893{random.randint(1000000000, 9999999999)}",
                }
                self._exec("product.product", "write", [[vid], vals])
                updated.append(int(vid))
        return updated

    def _create_order_chunk(
        self, vals_list: list[dict[str, Any]], dirty_data: bool
    ) -> tuple[list[int], list[int]]:
        """Tạo 1 lô đơn (kèm dòng hàng). Thử lại tối đa CHUNK_RETRIES lần nếu lỗi tạm thời do ghi đồng thời."""
        attempt = 0
        while True:
            try:
                created = self._exec("sale.order", "create", [vals_list])
                break
            except xmlrpc.client.Fault as exc:
                attempt += 1
                if attempt > CHUNK_RETRIES or not _is_transient(exc):
                    raise
                time.sleep(0.5 * attempt + random.random() * 0.5)
        chunk_order_ids = [int(x) for x in (created if isinstance(created, list) else [created])]
        chunk_line_ids = [
            int(x)
            for x in self._exec("sale.order.line", "search", [[("order_id", "in", chunk_order_ids)]])
        ]
        if dirty_data:
            try:
                recs = self._exec("sale.order", "read", [chunk_order_ids, ["name"]])
                for rec in recs:
                    if rec.get("name"):
                        self._exec(
                            "sale.order",
                            "write",
                            [[int(rec["id"])], {"name": self._maybe_dirty(rec["name"], True)}],
                        )
            except Exception:
                pass
        return chunk_order_ids, chunk_line_ids

    def insert_sales_orders(
        self,
        count: int,
        min_lines: int = 1,
        max_lines: int = 3,
        dirty_data: bool = False,
    ) -> dict[str, list[int]]:
        if count <= 0:
            return {"sale_order": [], "sale_order_line": []}
        order_ids: list[int] = []
        line_ids: list[int] = []
        min_l = max(1, min_lines)
        max_l = max(min_l, max_lines)
        order_time = datetime.now(timezone.utc).replace(tzinfo=None)
        order_time_text = order_time.strftime("%Y-%m-%d %H:%M:%S")

        with self._lock:
            partners = self._refresh_partners(order_time)
            if not partners:
                pid = int(
                    self._exec(
                        "res.partner",
                        "create",
                        [{"name": "Sim Bootstrap Customer", "city": "Hanoi"}],
                    )
                )
                partners.append(pid)

            templates = self._refresh_templates(order_time)
            if not templates:
                tid = int(
                    self._exec(
                        "product.template",
                        "create",
                        [{"name": "Sim Bootstrap Product", "list_price": 99.0, "type": "consu", "sale_ok": True}],
                    )
                )
                templates.append(tid)

            # Bootstrap creates must happen before the timestamp used for the order.
            # This keeps the generated order and its dimensions in the same source-time window.
            order_time = datetime.now(timezone.utc).replace(tzinfo=None)
            order_time_text = order_time.strftime("%Y-%m-%d %H:%M:%S")

            # Tìm variant MỘT lần cho cả batch (thay vì 1 lần search cho mỗi dòng hàng).
            variant_rows = self._exec(
                "product.product",
                "search_read",
                [[("product_tmpl_id", "in", templates), ("create_date", "<=", order_time_text)]],
                {"fields": ["id", "product_tmpl_id"]},
            )
            variants_by_template: dict[int, list[int]] = {}
            for row in variant_rows:
                variants_by_template.setdefault(int(row["product_tmpl_id"][0]), []).append(int(row["id"]))
            usable_templates = [t for t in templates if t in variants_by_template]
            if not usable_templates:
                raise RuntimeError("No product.template with product.product variants available for orders.")

            # Chuẩn bị dữ liệu cho tất cả các lô ngay trong lúc giữ lock (rẻ, chỉ là random trong RAM).
            chunks: list[list[dict[str, Any]]] = []
            for chunk_start in range(0, count, ORDER_CREATE_CHUNK):
                chunk_size = min(ORDER_CREATE_CHUNK, count - chunk_start)
                vals_list: list[dict[str, Any]] = []
                for _ in range(chunk_size):
                    lines = []
                    for _ in range(random.randint(min_l, max_l)):
                        tmpl_id = random.choice(usable_templates)
                        lines.append(
                            (0, 0, {
                                "product_id": random.choice(variants_by_template[tmpl_id]),
                                "product_uom_qty": random.randint(1, 10),
                            })
                        )
                    vals_list.append(
                        {
                            "partner_id": random.choice(partners),
                            "date_order": order_time_text,
                            "client_order_ref": self._maybe_dirty(
                                f"REF-{random.randint(10000, 99999)}", dirty_data
                            ),
                            "order_line": lines,
                        }
                    )
                chunks.append(vals_list)
            self._ensure_uid()  # đăng nhập 1 lần trước khi các luồng dùng chung uid

        # Gửi các lô SONG SONG (ngoài lock): mỗi lô = 1 lần create (đơn + dòng hàng) + 1 lần search id dòng hàng.
        workers = max(1, min(_parallelism(), len(chunks)))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="sim-order") as pool:
            results = list(pool.map(lambda vals: self._create_order_chunk(vals, dirty_data), chunks))
        for chunk_order_ids, chunk_line_ids in results:
            order_ids.extend(chunk_order_ids)
            line_ids.extend(chunk_line_ids)
        # New orders stay draft. Only a later update may advance or cancel them.
        return {"sale_order": order_ids, "sale_order_line": line_ids}

    def update_sales_orders(
        self, count: int, dirty_data: bool = False, cancel_ratio: float = 0.0,
        confirm_ratio: float = 0.4,
    ) -> list[int]:
        if count <= 0:
            return []
        updated: list[int] = []
        with self._lock:
            order_ids = self._exec("sale.order", "search", [[]], {"limit": 500, "order": "id desc"})
            if not order_ids:
                return []
            targets = random.sample(list(order_ids), k=min(count, len(order_ids)))
            records = self._exec("sale.order", "read", [targets, ["id", "state", "name"]])
            for rec in records:
                oid = int(rec["id"])
                state = rec.get("state")
                ref = self._maybe_dirty(f"UPD-{random.randint(1000, 9999)}", dirty_data)
                vals: dict[str, Any] = {"client_order_ref": ref}
                if dirty_data and rec.get("name"):
                    clean_name = rec["name"].strip().rstrip("_")
                    vals["name"] = self._maybe_dirty(clean_name, True)

                # Cancellation takes priority. Each update performs at most one
                # transition; cancel is terminal and unknown states stay unchanged.
                cancel = state in {"draft", "sent", "sale"} and random.random() < cancel_ratio
                advance = not cancel and state in {"draft", "sent"} and random.random() < confirm_ratio
                if advance and state == "draft":
                    vals["state"] = "sent"
                self._exec("sale.order", "write", [[oid], vals])
                if cancel:
                    self._exec("sale.order", "action_cancel", [[oid]])
                elif advance and state == "sent":
                    self._exec("sale.order", "action_confirm", [[oid]])
                updated.append(oid)
        return updated
