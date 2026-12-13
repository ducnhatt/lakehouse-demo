# Bootstrap a new MinIO lab. Re-running synchronizes user secrets and policies from .env.
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $projectRoot '.env'
if (-not (Test-Path -LiteralPath $envFile -PathType Leaf)) {
    throw 'Missing .env. Start with setup.ps1 prepare and fill its values.'
}
$bootstrap = @'
set -eu
: "${MINIO_ROOT_USER:?Missing root user}"
: "${MINIO_ROOT_PASSWORD:?Missing root password}"
: "${MINIO_INGEST_ACCESS_KEY:?Missing ingest access key}"
: "${MINIO_INGEST_SECRET_KEY:?Missing ingest secret key}"
: "${MINIO_TRANSFORM_ACCESS_KEY:?Missing transform access key}"
: "${MINIO_TRANSFORM_SECRET_KEY:?Missing transform secret key}"
: "${MINIO_TRINO_ACCESS_KEY:?Missing trino access key}"
: "${MINIO_TRINO_SECRET_KEY:?Missing trino secret key}"

mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc admin info local
mc mb --ignore-existing local/lakehouse
mc anonymous set none local/lakehouse

mc admin policy create local lakehouse_ingest /policies/ingest.json
mc admin policy create local lakehouse_transform /policies/transform.json
mc admin policy create local lakehouse_trino /policies/trino.json

mc admin user add local "$MINIO_INGEST_ACCESS_KEY" "$MINIO_INGEST_SECRET_KEY"
mc admin policy attach local lakehouse_ingest --user "$MINIO_INGEST_ACCESS_KEY"
mc admin user add local "$MINIO_TRANSFORM_ACCESS_KEY" "$MINIO_TRANSFORM_SECRET_KEY"
mc admin policy attach local lakehouse_transform --user "$MINIO_TRANSFORM_ACCESS_KEY"
mc admin user add local "$MINIO_TRINO_ACCESS_KEY" "$MINIO_TRINO_SECRET_KEY"
mc admin policy attach local lakehouse_trino --user "$MINIO_TRINO_ACCESS_KEY"

mc admin user ls local
# end
'@
$bootstrap.Replace("`r`n", "`n") | docker run --rm -i `
    --network lakehouse-platform_default `
    --env-file $envFile `
    --mount "type=bind,source=$projectRoot/infrastructure/minio/policies,target=/policies,readonly" `
    --entrypoint /bin/sh lakehouse-mc:RELEASE.2025-08-13T08-35-41Z -s
if ($LASTEXITCODE -ne 0) {
    throw 'MinIO initialization failed. Review the output above.'
}
