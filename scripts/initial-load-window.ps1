# Read the oldest source write_date; does not modify Odoo or trigger a DAG.
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$composeArgs = @(
    '--project-directory', $projectRoot,
    '--env-file', (Join-Path $projectRoot '.env'),
    '-f', (Join-Path $projectRoot 'compose/odoo_docker_compose.yml')
)
$reader = @'
import psycopg2
from simulator.config import SimulatorSettings

settings = SimulatorSettings()
connection = psycopg2.connect(
    host=settings.pg_host, port=settings.pg_port, dbname=settings.pg_db,
    user=settings.pg_user, password=settings.pg_password,
)
try:
    cursor = connection.cursor()
    cursor.execute("""
        WITH source_min AS (
            SELECT MIN(write_date) AS oldest FROM public.res_partner
            UNION ALL SELECT MIN(write_date) FROM public.product_product
            UNION ALL SELECT MIN(write_date) FROM public.product_template
            UNION ALL SELECT MIN(write_date) FROM public.sale_order
            UNION ALL SELECT MIN(write_date) FROM public.sale_order_line
        )
        SELECT MIN(oldest),
               GREATEST(0, CEIL(EXTRACT(EPOCH FROM (
                   (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - MIN(oldest)
               )) / 3600)::integer + 2)
        FROM source_min
    """)
    oldest, hours = cursor.fetchone()
    if oldest is None:
        raise RuntimeError("Source tables are empty. Create Odoo demo data before the first load.")
    print("oldest_write_date_utc:", oldest)
    print("suggested_lookback_hours:", hours)
finally:
    connection.close()
'@
$reader.Replace("`r`n", "`n") | docker compose @composeArgs exec -T simulator python -
if ($LASTEXITCODE -ne 0) {
    throw 'Unable to calculate the initial load window. Check source database and simulator configuration.'
}
