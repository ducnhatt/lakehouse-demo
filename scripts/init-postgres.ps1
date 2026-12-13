$ErrorActionPreference = 'Stop'

$projectRoot = Split-Path -Parent $PSScriptRoot
$composePath = Join-Path $projectRoot 'compose\odoo_docker_compose.yml'
$composeArgs = @('--project-directory', $projectRoot, '-f', $composePath)

$environment = docker compose @composeArgs config --environment
if ($LASTEXITCODE -ne 0) {
    throw 'Unable to read the Odoo Compose environment.'
}

$settings = @{}
foreach ($line in $environment) {
    if ($line -match '^(ICEBERG_JDBC_USER|ICEBERG_JDBC_PASSWORD|AIRFLOW_DB_PASSWORD)=(.*)$') {
        $settings[$Matches[1]] = $Matches[2]
    }
}

if ($settings['ICEBERG_JDBC_USER'] -cne 'iceberg') {
    throw 'Set ICEBERG_JDBC_USER=iceberg in .env.'
}
foreach ($name in @('ICEBERG_JDBC_PASSWORD', 'AIRFLOW_DB_PASSWORD')) {
    if ([string]::IsNullOrWhiteSpace($settings[$name])) {
        throw "Set $name in .env before running this script."
    }
}

# Encode values for safe transport into psql. PostgreSQL quotes them with format().
$icebergPassword = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($settings['ICEBERG_JDBC_PASSWORD']))
$airflowPassword = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($settings['AIRFLOW_DB_PASSWORD']))

$sql = @"
SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L',
              target.role_name, convert_from(decode(target.password_b64, 'base64'), 'UTF8'))
FROM (VALUES ('iceberg', '$icebergPassword'), ('airflow', '$airflowPassword'))
    AS target(role_name, password_b64)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = target.role_name)
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', target.database_name, target.role_name)
FROM (VALUES ('iceberg_catalog', 'iceberg'), ('airflow', 'airflow'))
    AS target(database_name, role_name)
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = target.database_name)
\gexec

SELECT datname AS database_name, pg_get_userbyid(datdba) AS owner
FROM pg_database
WHERE datname IN ('iceberg_catalog', 'airflow')
ORDER BY datname;
"@

$sql | docker compose @composeArgs exec -T db psql -X -v ON_ERROR_STOP=1 -U odoo -d postgres
if ($LASTEXITCODE -ne 0) {
    throw 'PostgreSQL initialization failed. Check that the Odoo db service is running and review the psql error.'
}
