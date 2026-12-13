from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from simulator.engine import PRESETS, BatchConfig, PeriodicConfig, SimulationEngine

STATIC_DIR = Path(__file__).resolve().parent / "static"

engine = SimulationEngine()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        engine.db.ensure_ledger()
    except Exception as exc:
        engine.log("warning", f"Ledger bootstrap deferred (DB not ready yet): {exc}")
    yield
    engine.stop_periodic()


app = FastAPI(
    title="Odoo Lakehouse Update Simulator",
    description="Interactive generator for rows, schema drift, and late-arriving data against Odoo/PostgreSQL.",
    version="1.0.0",
    lifespan=lifespan,
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class OdooCredentialsRequest(BaseModel):
    url: str | None = None
    db: str | None = None
    user: str | None = None
    password: str | None = None


class AddColumnRequest(BaseModel):
    table: str
    column_name: str = Field(..., min_length=1, max_length=63)
    sql_type: str = "VARCHAR(64)"
    populate_rows: int = Field(default=10, ge=0, le=5000)
    sample_value: str | None = None


class AlterColumnRequest(BaseModel):
    table: str
    column_name: str
    new_sql_type: str
    force_core_column: bool = False
    touch_rows: int = Field(default=5, ge=0, le=5000)


class DropColumnRequest(BaseModel):
    table: str
    column_name: str
    force_core_column: bool = False
    touch_rows: int = Field(default=5, ge=0, le=5000)


class LateArrivalRequest(BaseModel):
    table: str
    offset_minutes: int = Field(..., ge=1, le=10080)
    count: int = Field(default=5, ge=1, le=500)


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def health() -> dict[str, Any]:
    pg = engine.db.health_check()
    odoo = engine.odoo.health_check()
    return {
        "status": "ok" if pg["ok"] else "degraded",
        "postgres": pg,
        "odoo": odoo,
    }


@app.get("/api/status")
def status() -> dict[str, Any]:
    return engine.get_full_status()


@app.post("/api/connection/odoo")
def update_odoo_connection(req: OdooCredentialsRequest) -> dict[str, Any]:
    res = engine.odoo.update_credentials(
        url=req.url,
        db=req.db,
        user=req.user,
        password=req.password,
    )
    level = "success" if res["ok"] else "error"
    engine.log(level, f"Odoo connection check ({res.get('user')}@{res.get('database')}): {'OK' if res['ok'] else res.get('error')}")
    return res


@app.post("/api/runs/single")
def run_single(cfg: BatchConfig) -> dict[str, Any]:
    return engine.run_once(cfg, source="manual")


@app.post("/api/periodic/start")
def start_periodic(cfg: PeriodicConfig) -> dict[str, Any]:
    return engine.start_periodic(cfg)


@app.post("/api/periodic/pause")
def pause_periodic() -> dict[str, Any]:
    return engine.pause_periodic()


@app.post("/api/periodic/resume")
def resume_periodic() -> dict[str, Any]:
    return engine.resume_periodic()


@app.post("/api/periodic/stop")
def stop_periodic() -> dict[str, Any]:
    return engine.stop_periodic()


@app.get("/api/presets")
def list_presets() -> list[dict[str, Any]]:
    return list(PRESETS.values())


@app.post("/api/presets/{preset_id}")
def trigger_preset(preset_id: str) -> dict[str, Any]:
    try:
        return engine.run_preset(preset_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"Preset '{preset_id}' failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/schema/{table}")
def inspect_schema(table: str) -> dict[str, Any]:
    try:
        return engine.db.inspect_table_schema(table)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/schema-mutations")
def list_schema_mutations(include_reverted: bool = False) -> list[dict[str, Any]]:
    return engine.db.list_mutations(include_reverted=include_reverted)


@app.post("/api/schema/add-column")
def add_column(req: AddColumnRequest) -> dict[str, Any]:
    try:
        res = engine.db.add_column(
            table=req.table,
            column_name=req.column_name,
            sql_type=req.sql_type,
            populate_rows=req.populate_rows,
            sample_value=req.sample_value,
        )
        engine.log(
            "warning",
            f"Schema ADD COLUMN {res['table']}.{res['column']} ({res['pg_type']}), populated {res['populated_rows']} rows",
            res,
        )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"ADD COLUMN failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/schema/alter-type")
def alter_column(req: AlterColumnRequest) -> dict[str, Any]:
    try:
        res = engine.db.alter_column_type(
            table=req.table,
            column_name=req.column_name,
            new_sql_type=req.new_sql_type,
            force_core_column=req.force_core_column,
            touch_rows=req.touch_rows,
        )
        engine.log(
            "warning",
            f"Schema ALTER TYPE {res['table']}.{res['column']}: {res['previous_type']} -> {res['new_type']}",
            res,
        )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"ALTER TYPE failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/schema/drop-column")
def drop_column(req: DropColumnRequest) -> dict[str, Any]:
    try:
        res = engine.db.drop_column(
            table=req.table,
            column_name=req.column_name,
            force_core_column=req.force_core_column,
            touch_rows=req.touch_rows,
        )
        engine.log(
            "warning",
            f"Schema DROP COLUMN {res['table']}.{res['column']} (was {res['previous_type']})",
            res,
        )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"DROP COLUMN failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/schema/revert/{ledger_id}")
def revert_mutation(ledger_id: int) -> dict[str, Any]:
    try:
        res = engine.db.revert_mutation(ledger_id)
        engine.log("success", f"Reverted schema mutation #{ledger_id} ({res.get('table')}.{res.get('column')})", res)
        return res
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"Revert #{ledger_id} failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/schema/revert-all")
def revert_all_mutations() -> dict[str, Any]:
    try:
        results = engine.db.revert_all()
        engine.log("success", f"Reverted {len(results)} active schema mutation(s).")
        return {"reverted_count": len(results), "results": results}
    except Exception as exc:
        engine.log("error", f"Revert-all failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/late-arrival/shift")
def shift_late_arrival(req: LateArrivalRequest) -> dict[str, Any]:
    try:
        res = engine.db.backdate_rows(
            table=req.table,
            offset_minutes=req.offset_minutes,
            count=req.count,
        )
        engine.log(
            "info",
            f"Backdated {res['updated_count']} row(s) in {res['table']} by -{res['offset_minutes']}m "
            f"(new write_date={res['new_write_date_utc']})",
            res,
        )
        return res
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        engine.log("error", f"Late-arrival shift failed: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/api/logs")
def get_logs(limit: int = 100) -> list[dict[str, Any]]:
    return engine.get_logs(limit=min(max(limit, 1), 250))


@app.post("/api/logs/clear")
def clear_logs() -> dict[str, str]:
    engine.clear_logs()
    return {"status": "cleared"}
