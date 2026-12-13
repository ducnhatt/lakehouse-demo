from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class TableMetadata:
    name: str
    channel: str  # "odoo" or "postgres"
    lookback_hours: int
    description: str
    supports_dirty_data: bool = True
    odoo_model: str | None = None


MANAGED_TABLES: dict[str, TableMetadata] = {
    "sale_order": TableMetadata(
        name="sale_order",
        channel="odoo",
        lookback_hours=1,
        description="Sales order headers (draft -> sent -> sale)",
        supports_dirty_data=True,
        odoo_model="sale.order",
    ),
    "sale_order_line": TableMetadata(
        name="sale_order_line",
        channel="odoo",
        lookback_hours=1,
        description="Sales order line items (created with orders)",
        supports_dirty_data=False,
        odoo_model="sale.order.line",
    ),
    "res_partner": TableMetadata(
        name="res_partner",
        channel="odoo",
        lookback_hours=2,
        description="Customers & contacts",
        supports_dirty_data=True,
        odoo_model="res.partner",
    ),
    "product_template": TableMetadata(
        name="product_template",
        channel="odoo",
        lookback_hours=0,
        description="Product catalog templates & list prices",
        supports_dirty_data=True,
        odoo_model="product.template",
    ),
    "product_product": TableMetadata(
        name="product_product",
        channel="odoo",
        lookback_hours=4,
        description="Product variants (barcodes, SKUs)",
        supports_dirty_data=True,
        odoo_model="product.product",
    ),
    "test": TableMetadata(
        name="test",
        channel="postgres",
        lookback_hours=1,
        description="Dedicated sandbox table for WAP & breaking schema drift demos",
        supports_dirty_data=True,
        odoo_model=None,
    ),
}

# Mirrors spark/jobs/contracts/bronze/*.json for UI visibility when contracts dir isn't mounted
DEFAULT_CONTRACTS_DIR = os.environ.get("BRONZE_CONTRACTS_DIR", "/opt/lakehouse/contracts/bronze")


@dataclass
class SimulatorSettings:
    odoo_url: str = field(default_factory=lambda: os.environ.get("ODOO_URL", "http://web:8069"))
    odoo_db: str = field(default_factory=lambda: os.environ.get("ODOO_DATABASE", "odoo_db"))
    odoo_user: str = field(default_factory=lambda: os.environ.get("ODOO_WEB_USER", "demo"))
    odoo_password: str = field(default_factory=lambda: os.environ.get("ODOO_WEB_PASSWORD", "demo"))
    pg_host: str = field(default_factory=lambda: os.environ.get("PG_HOST", "db"))
    pg_port: int = field(default_factory=lambda: int(os.environ.get("PG_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: os.environ.get("PG_DATABASE", os.environ.get("ODOO_DATABASE", "odoo_db")))
    pg_user: str = field(default_factory=lambda: os.environ.get("ODOO_JDBC_USER", "odoo"))
    pg_password: str = field(default_factory=lambda: os.environ.get("ODOO_JDBC_PASSWORD", "odoo"))
    contracts_dir: str = field(default_factory=lambda: DEFAULT_CONTRACTS_DIR)
