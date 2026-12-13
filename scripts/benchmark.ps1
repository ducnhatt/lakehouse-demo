[CmdletBinding()]
param(
    [Parameter(Mandatory=$true, Position=0)]
    [ValidateSet('collect','stop','list','report')]
    [string]$Action,
    [string]$OutputDirectory,
    [ValidateRange(2,300)][int]$IntervalSeconds=5,
    [ValidateRange(0,86400)][int]$DurationSeconds=0,
    [string]$ApplicationId,
    [string]$ContainerPrefix='lakehouse-',
    [string]$SchedulerContainer='lakehouse-platform-airflow-scheduler-1',
    [string]$SparkUi='http://127.0.0.1:4040'
)
$ErrorActionPreference='Stop'
$repoRoot=Split-Path -Parent $PSScriptRoot
$dockerCommand=Get-Command docker -ErrorAction SilentlyContinue
if ($dockerCommand) { $dockerExe=$dockerCommand.Source }
else {
    $dockerExe=Join-Path $env:LOCALAPPDATA 'Programs/DockerDesktop/resources/bin/docker.exe'
    if (-not (Test-Path -LiteralPath $dockerExe)) { throw 'Docker CLI not found.' }
}
$utf8=[System.Text.UTF8Encoding]::new($false)
function Save-Json($Path,$Value) {
    [IO.File]::WriteAllText($Path, (ConvertTo-Json -InputObject $Value -Depth 50), $utf8)
}
function Get-UtcMillis { [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() }
function Get-Containers {
    $lines=& $dockerExe ps -a --format '{{json .}}'
    if ($LASTEXITCODE -ne 0) { throw 'docker ps failed.' }
    @($lines | ForEach-Object { $_ | ConvertFrom-Json } |
        Where-Object { $_.Names.StartsWith($ContainerPrefix) } |
        Select-Object -ExpandProperty Names)
}
function Get-States($Names) {
    if (-not $Names.Count) { return @() }
    $format='{"name":{{json .Name}},"status":{{json .State.Status}},"oom_killed":{{json .State.OOMKilled}},"exit_code":{{json .State.ExitCode}},"restart_count":{{.RestartCount}},"started_at":{{json .State.StartedAt}},"finished_at":{{json .State.FinishedAt}}}'
    $lines=& $dockerExe inspect --format $format @Names 2>$null
    if ($LASTEXITCODE -ne 0) { throw 'docker inspect failed.' }
    @($lines | ForEach-Object { $_ | ConvertFrom-Json })
}
function Get-SparkSample {
    $result=@{observed_at_ms=(Get-UtcMillis); available=$false; storage_ok=$false; errors=@()}
    try {
        $response=Invoke-RestMethod -Uri "$SparkUi/api/v1/applications" -TimeoutSec 2
        $apps=@($response | ForEach-Object { $_ } | Where-Object { $_ -and $_.id })
        if (-not $apps.Count) { return $result }
        $app=$apps[0]
        $result.available=$true
        $result.app_id=$app.id
        $result.app_name=$app.name
        $base="$SparkUi/api/v1/applications/$($app.id)"
        try {
            $response=Invoke-RestMethod -Uri "$base/storage/rdd" -TimeoutSec 2
            $rdds=@($response | ForEach-Object { $_ })
            $result.rdds=@($rdds | Select-Object id,numPartitions,numCachedPartitions,memoryUsed,diskUsed)
            $result.storage_ok=$true
        } catch { $result.errors+= 'storage endpoint unavailable' }
        try {
            $response=Invoke-RestMethod -Uri "$base/executors" -TimeoutSec 2
            $executors=@($response | ForEach-Object { $_ })
            $result.executors=@($executors | Select-Object id,hostPort,isActive,totalCores,activeTasks,memoryUsed,diskUsed,maxMemory,totalGCTime,totalDuration,peakMemoryMetrics)
        } catch { $result.errors+= 'executors endpoint unavailable' }
    } catch { $result.errors+= 'Spark UI unavailable (normal before/after application)' }
    return $result
}

if ($Action -eq 'list') {
    $json=& $dockerExe exec $SchedulerContainer python /opt/lakehouse/jobs/benchmark_metrics.py list
    if ($LASTEXITCODE -ne 0) { throw 'Cannot list Spark event logs.' }
    $applications=($json -join [Environment]::NewLine) | ConvertFrom-Json
    $applications | ForEach-Object { $_ } | Select-Object id,name,start_ms | Format-Table -AutoSize -Wrap
    exit
}
if (-not $OutputDirectory) {
    if ($Action -ne 'collect') { throw 'Provide -OutputDirectory used by collect.' }
    $OutputDirectory=Join-Path $repoRoot ('tmp/bronze-benchmarks/' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
}
$outputPath=[IO.Path]::GetFullPath($OutputDirectory)
if ($Action -eq 'stop') {
    if (-not (Test-Path -LiteralPath (Join-Path $outputPath 'capture.json'))) { throw 'No capture.json in this directory.' }
    [IO.File]::WriteAllText((Join-Path $outputPath 'STOP'), 'stop', $utf8)
    Write-Host 'Stop requested. Collector will finish its current sample.'
    exit
}
if ($Action -eq 'collect') {
    if (Test-Path -LiteralPath $outputPath) { throw 'Use a new output directory for each capture; existing results are never overwritten.' }
    $null=New-Item -ItemType Directory -Path $outputPath
    $infoJson=& $dockerExe info --format '{"cpu_count":{{.NCPU}},"memory_bytes":{{.MemTotal}},"server_version":{{json .ServerVersion}}}'
    if ($LASTEXITCODE -ne 0) { throw 'Docker Engine is unavailable.' }
    $names=Get-Containers
    if (-not $names.Count) { throw "No containers with prefix $ContainerPrefix" }
    $metadata=@{
        started_at_utc=[DateTime]::UtcNow.ToString('o')
        requested_interval_seconds=$IntervalSeconds
        docker_info=($infoJson | ConvertFrom-Json)
        container_prefix=$ContainerPrefix
        initial_containers=$names
        initial_states=@(Get-States $names)
        spark_ui=$SparkUi
        scope='Container CPU/RAM and live Spark cache. No workload is triggered.'
    }
    Save-Json (Join-Path $outputPath 'capture.json') $metadata
    Write-Host "Capturing to: $outputPath"
    Write-Host 'Trigger bronze_benchmark in Airflow after this message.'
    Write-Host "To stop from another terminal: .\scripts\benchmark.ps1 stop -OutputDirectory '$outputPath'"
    $clock=[Diagnostics.Stopwatch]::StartNew()
    $seen=@{}
    try {
        while ($true) {
            if (Test-Path -LiteralPath (Join-Path $outputPath 'STOP')) { break }
            if ($DurationSeconds -gt 0 -and $clock.Elapsed.TotalSeconds -ge $DurationSeconds) { break }
            $cycle=[Diagnostics.Stopwatch]::StartNew()
            $sample=@{capture_started_ms=(Get-UtcMillis); docker_stats=@(); container_states=@()}
            try {
                $names=Get-Containers
                $states=@(Get-States $names)
                $sample.container_states=$states
                $running=@($states | Where-Object {$_.status -eq 'running'} | ForEach-Object {$_.name.TrimStart('/')})
                $sample.expected_running_containers=$running.Count
                if ($running.Count) {
                    $stats=& $dockerExe stats --no-stream --format '{{json .}}' @running 2>$null
                    if ($LASTEXITCODE -ne 0) { throw 'docker stats failed.' }
                    $sample.docker_stats=@($stats | ForEach-Object {$_ | ConvertFrom-Json})
                }
            } catch { $sample.docker_error=$_.Exception.Message }
            $sample.spark=Get-SparkSample
            if ($sample.spark.available -and $sample.spark.app_id -and -not $seen.ContainsKey($sample.spark.app_id)) {
                $seen[$sample.spark.app_id]=$true
                Write-Host "Spark: $($sample.spark.app_id) $($sample.spark.app_name)"
            }
            $sample.capture_ended_ms=Get-UtcMillis
            [IO.File]::AppendAllText(
                (Join-Path $outputPath 'samples.jsonl'),
                (ConvertTo-Json -InputObject $sample -Depth 30 -Compress) + [Environment]::NewLine, $utf8
            )
            $remaining=[Math]::Max(0, $IntervalSeconds*1000-$cycle.ElapsedMilliseconds)
            if ($remaining -gt 0) { Start-Sleep -Milliseconds ([int]$remaining) }
        }
    } finally {
        Save-Json (Join-Path $outputPath 'capture-end.json') @{
            ended_at_utc=[DateTime]::UtcNow.ToString('o')
            elapsed_seconds=$clock.Elapsed.TotalSeconds
            application_ids=@($seen.Keys)
        }
        Write-Host "Samples saved: $outputPath"
    }
    exit
}
if ($Action -eq 'report') {
    if (-not $ApplicationId -or $ApplicationId -notmatch '^app-[A-Za-z0-9_-]+$') {
        throw 'Provide -ApplicationId app-... for the load application (not bench-prepare). Use list to find it.'
    }
    $samplesPath=Join-Path $outputPath 'samples.jsonl'
    $capturePath=Join-Path $outputPath 'capture.json'
    if (-not (Test-Path -LiteralPath $samplesPath)) { throw 'samples.jsonl missing.' }
    $reportPath=Join-Path $outputPath $ApplicationId
    if (Test-Path -LiteralPath $reportPath) { throw 'Report already exists. Use another capture copy to regenerate.' }
    $parseWarnings=@()
    $samples=@(Get-Content -LiteralPath $samplesPath -Encoding UTF8 | ForEach-Object {
        try { $_ | ConvertFrom-Json } catch { $parseWarnings+='An incomplete sample line was skipped.' }
    })
    $payload=@{
        metadata=(Get-Content -LiteralPath $capturePath -Raw -Encoding UTF8 | ConvertFrom-Json)
        samples=$samples
        warnings=$parseWarnings
    }
    $OutputEncoding=[Text.UTF8Encoding]::new($false)
    $raw=(ConvertTo-Json -InputObject $payload -Depth 50 -Compress) |
        & $dockerExe exec -i $SchedulerContainer python /opt/lakehouse/jobs/benchmark_metrics.py report --app-id $ApplicationId
    if ($LASTEXITCODE -ne 0) { throw 'Event-log analysis failed; raw capture remains intact.' }
    $report=($raw -join [Environment]::NewLine) | ConvertFrom-Json
    $null=New-Item -ItemType Directory -Path $reportPath
    Save-Json (Join-Path $reportPath 'report.json') $report
    $report.stages | Export-Csv -LiteralPath (Join-Path $reportPath 'stages.csv') -NoTypeInformation -Encoding UTF8
    $report.tasks | Export-Csv -LiteralPath (Join-Path $reportPath 'tasks.csv') -NoTypeInformation -Encoding UTF8
    $report.sql | Select-Object execution_id,phase,description,start_ms,end_ms,duration_ms |
        Export-Csv -LiteralPath (Join-Path $reportPath 'sql.csv') -NoTypeInformation -Encoding UTF8
    $report.observations.container_peaks |
        Export-Csv -LiteralPath (Join-Path $reportPath 'containers.csv') -NoTypeInformation -Encoding UTF8
    $report.observations.cache_samples |
        Export-Csv -LiteralPath (Join-Path $reportPath 'cache.csv') -NoTypeInformation -Encoding UTF8
    $summary=@(
        "# Bronze benchmark: $ApplicationId",
        "",
        "Application: $($report.application.name)",
        "Spark application duration: $($report.application.duration_ms) ms",
        "Event log complete: $($report.application.event_log_complete)",
        "Failed Spark jobs: $($report.application.failed_jobs)",
        "",
        "Bronze tasks with output: $($report.bronze_write.tasks_with_output)",
        "Bronze records written by tasks: $($report.bronze_write.records_written)",
        "Largest writer task share: $($report.bronze_write.max_task_record_share)",
        "Writer executors: $($report.bronze_write.executors -join ', ')",
        "Iceberg commit verified: false (verify Airflow outcome and table snapshot separately)",
        "",
        "System sampled RAM peak: $($report.observations.system_ram_peak_mib) MiB",
        "Sum of separate container RAM peaks: $($report.observations.sum_individual_ram_peaks_mib) MiB",
        "Observed cache RAM peak: $($report.observations.cache_ram_peak_mib) MiB",
        "Observed cache disk peak: $($report.observations.cache_disk_peak_mib) MiB",
        "Sample count inside application: $($report.observations.sample_count)",
        "",
        "## Warnings"
    )
    foreach($warning in $report.warnings) { $summary+= "- $warning" }
    $summary+= ""; $summary+= "## Interpretation"
    foreach($note in $report.observations.notes) { $summary+= "- $note" }
    [IO.File]::WriteAllLines((Join-Path $reportPath 'summary.md'), [string[]]$summary, $utf8)
    Write-Host "Report: $reportPath"
    $report.stages | Select-Object stage_id,stage_attempt,phase,duration_ms,tasks_with_output,output_records | Format-Table -AutoSize
    foreach($warning in $report.warnings) { Write-Warning $warning }
}
