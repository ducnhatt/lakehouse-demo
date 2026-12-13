[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('up', 'status', 'stop', 'config')]
    [string]$Action,

    [switch]$SourceOnly,
    [switch]$Build,

    # For first-time setup, use -Services minio before starting the full platform.
    [string[]]$Services = @()
)

$ErrorActionPreference = 'Stop'

if (($Build -or $Services.Count -gt 0) -and $Action -ne 'up') {
    throw '-Build and -Services are only supported with up.'
}
if ($SourceOnly -and $Services.Count -gt 0) {
    throw 'Use -SourceOnly without -Services.'
}

$projectRoot = Split-Path -Parent $PSScriptRoot
$sourceCompose = @(
    '--project-directory', $projectRoot,
    '-f', (Join-Path $projectRoot 'compose/odoo_docker_compose.yml')
)
$platformCompose = @(
    '--project-directory', $projectRoot,
    '-f', (Join-Path $projectRoot 'compose/lakehouse_docker_compose.yml'),
    '-f', (Join-Path $projectRoot 'compose/spark_standalone_compose.yml'),
    '-f', (Join-Path $projectRoot 'compose/airflow_compose.yml'),
    '--profile', 'airflow'
)

function Invoke-Compose {
    param([string[]]$ComposeOptions, [string[]]$CommandOptions)

    & docker compose @ComposeOptions @CommandOptions
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed (exit $LASTEXITCODE): $($CommandOptions -join ' ')"
    }
}

switch ($Action) {
    'config' {
        Invoke-Compose $sourceCompose @('config', '--quiet')
        if (-not $SourceOnly) {
            Invoke-Compose $platformCompose @('config', '--quiet')
        }
        Write-Host 'Compose configuration is valid.'
    }
    'up' {
        # Validate both models before creating containers.
        Invoke-Compose $sourceCompose @('config', '--quiet')
        if (-not $SourceOnly) {
            Invoke-Compose $platformCompose @('config', '--quiet')
        }

        & docker network inspect odoo-datalake-v2 *> $null
        if ($LASTEXITCODE -ne 0) {
            & docker network create odoo-datalake-v2
            if ($LASTEXITCODE -ne 0) {
                throw 'Unable to create network odoo-datalake-v2. Check Docker Desktop.'
            }
        }

        # --wait waits for the PostgreSQL and Simulator healthchecks before starting the platform.
        $sourceUpOptions = @('up', '-d', '--wait', '--wait-timeout', '120')
        if ($Build) { $sourceUpOptions += '--build' }
        Invoke-Compose $sourceCompose $sourceUpOptions
        if (-not $SourceOnly) {
            $upOptions = @('up', '-d')
            if ($Build) { $upOptions += '--build' }
            $upOptions += $Services
            Invoke-Compose $platformCompose $upOptions
        }
    }
    'status' {
        Write-Host 'Source stack:'
        Invoke-Compose $sourceCompose @('ps', '-a')
        if (-not $SourceOnly) {
            Write-Host 'Platform stack:'
            Invoke-Compose $platformCompose @('ps', '-a')
        }
    }
    'stop' {
        # Stop the platform first so its database connections can close.
        if (-not $SourceOnly) {
            Invoke-Compose $platformCompose @('stop')
        }
        Invoke-Compose $sourceCompose @('stop')
    }
}
