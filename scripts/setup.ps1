[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('prepare', 'pull', 'build', 'source', 'ranger', 'minio', 'platform', 'catalog', 'status', 'stop', 'start')]
    [string]$Step
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $projectRoot '.env'
$common = @('--project-directory', $projectRoot, '--env-file', $envFile)
$source = $common + @('-f', (Join-Path $projectRoot 'compose/odoo_docker_compose.yml'))
$platform = $common + @(
    '-f', (Join-Path $projectRoot 'compose/lakehouse_docker_compose.yml'),
    '-f', (Join-Path $projectRoot 'compose/spark_standalone_compose.yml'),
    '-f', (Join-Path $projectRoot 'compose/airflow_compose.yml'),
    '--profile', 'airflow'
)
$ranger = $common + @('-f', (Join-Path $projectRoot 'compose/ranger_compose.yml'))

function Invoke-DockerChecked {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker failed (exit $LASTEXITCODE). Review the output above."
    }
}

function Invoke-Compose {
    param([string[]]$Files, [string[]]$Options)
    Invoke-DockerChecked compose @Files @Options
}

function Assert-LocalFiles {
    param([string[]]$Paths)
    foreach ($relativePath in $Paths) {
        $path = Join-Path $projectRoot $relativePath
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
            throw "Missing file: $relativePath. Follow the README security preparation step."
        }
        if ((Get-Item -LiteralPath $path).Length -eq 0) {
            throw "Empty file: $relativePath."
        }
    }
}

function Start-Source {
    Invoke-Compose $source @('up', '-d', '--wait', '--wait-timeout', '120', '--no-build', '--pull', 'never')
}

function Start-Ranger {
    Assert-LocalFiles @('infrastructure/trino/tls/ranger-trino-truststore.jks')
    Invoke-Compose $ranger @('up', '-d', '--no-build', '--pull', 'never')
    $deadline = (Get-Date).AddMinutes(4)
    while ((Get-Date) -lt $deadline) {
        try {
            $response = Invoke-WebRequest -UseBasicParsing -Uri 'http://localhost:6080/login.jsp' -TimeoutSec 3
            if ($response.StatusCode -eq 200) {
                Write-Host 'Ranger login page is ready. Verify admin login before initializing policies.'
                return
            }
        } catch {
            # Admin can take time to initialize its database on the first startup.
        }
        Start-Sleep -Seconds 2
    }
    throw 'Ranger login page is not ready. Check ranger-admin logs; no policy initialization was attempted.'
}

function Start-Platform {
    Assert-LocalFiles @(
        'infrastructure/trino/password.db',
        'infrastructure/trino/tls/trino.p12',
        'infrastructure/trino/tls/trino.crt'
    )
    Invoke-Compose $platform @('up', '-d', '--wait', '--wait-timeout', '180', '--no-build', '--pull', 'never')
    Write-Host 'Containers started. Also verify Spark workers, Thrift and Trino logs as described in README.'
}

Invoke-DockerChecked info --format '{{.ServerVersion}}'
if ($Step -eq 'prepare') {
    if (-not (Test-Path -LiteralPath $envFile)) {
        Copy-Item -LiteralPath (Join-Path $projectRoot '.env.example') -Destination $envFile
        Write-Host 'Created .env from .env.example. Fill its values before the next step.'
    } else {
        Write-Host 'Keeping existing .env.'
    }
    foreach ($network in @('odoo-datalake-v2', 'lakehouse-security')) {
        & docker network inspect $network *> $null
        if ($LASTEXITCODE -ne 0) {
            Invoke-DockerChecked network create $network
        } else {
            Write-Host "Keeping existing network: $network"
        }
    }
    return
}

Assert-LocalFiles @('.env')
switch ($Step) {
    'pull' {
        Invoke-Compose $source @('pull', 'web', 'db')
        Invoke-Compose $platform @(
            'pull', 'minio', 'trino', 'spark-master', 'spark-worker-1', 'spark-worker-2',
            'spark-events-init', 'spark-history', 'airflow-init', 'airflow-api-server'
        )
        Invoke-Compose $ranger @('pull')
        Invoke-DockerChecked pull httpd:2.4-alpine
    }
    'build' {
        Invoke-Compose $source @('build', 'simulator')
        # These images are also used by minio2..4 and airflow-dag-processor.
        Invoke-Compose $platform @('build', 'minio1', 'spark-thrift', 'airflow-scheduler')
        Invoke-DockerChecked build -t lakehouse-mc:RELEASE.2025-08-13T08-35-41Z (Join-Path $projectRoot 'infrastructure/minio-client')
    }
    'source' { Start-Source }
    'ranger' { Start-Ranger }
    'minio' {
        Invoke-Compose $platform @('up', '-d', '--wait', '--wait-timeout', '180', '--no-build', '--pull', 'never', 'minio')
    }
    'platform' { Start-Platform }
    'catalog' {
        Invoke-Compose $platform @(
            'exec', '-T', 'airflow-scheduler',
            '/home/airflow/dbt-venv/bin/python', '/opt/lakehouse/dbt/scripts/init_catalog.py'
        )
    }
    'status' {
        Invoke-Compose $source @('ps', '-a')
        Invoke-Compose $ranger @('ps', '-a')
        Invoke-Compose $platform @('ps', '-a')
    }
    'stop' {
        Invoke-Compose $platform @('stop')
        Invoke-Compose $source @('stop')
        Invoke-Compose $ranger @('stop')
    }
    'start' {
        Start-Ranger
        Start-Source
        Start-Platform
    }
}
