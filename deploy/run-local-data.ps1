[CmdletBinding()]
param(
    [ValidateRange(30, 86400)]
    [int]$IntervalSeconds = 300,
    [switch]$Batch,
    [switch]$Once
)

# The independent market-collector Docker service fetches every five minutes.
# This worker lands Kafka events and optionally runs VND Silver/Gold + MongoDB.
# Trained MLlib/GraphFrames models remain separate from the educational rules.
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$composeArgs = @(
    'compose',
    '--env-file', (Join-Path $projectRoot '.env'),
    '-f', (Join-Path $PSScriptRoot 'docker-compose.integration.yml'),
    '-f', (Join-Path $PSScriptRoot 'docker-compose.streaming.yml')
)
Push-Location $projectRoot
try {
    & docker @composeArgs up -d --no-build market-collector
    if ($LASTEXITCODE -ne 0) { throw 'Start/build the Docker Compose stack before running the data worker.' }
    Write-Host 'Local data worker started. The Docker market collector runs without a browser or web server.'
    Write-Host 'Press Ctrl+C to stop this worker; Docker data volumes are preserved.'
    do {
        $cycleStarted = [DateTime]::UtcNow
        $cycleId = 'local-' + $cycleStarted.ToString('yyyyMMddTHHmmssfffZ')
        Write-Host ("[{0}] Bronze cycle {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $cycleId)
        & docker @composeArgs run --rm -T --no-deps bronze-once python -m storage.jobs.kafka_to_bronze --run-id $cycleId --max-records 10000 --poll-timeout 10
        $bronzeExit = $LASTEXITCODE
        if ($bronzeExit -ne 0) {
            Write-Warning "Bronze failed with exit code $bronzeExit; batch was skipped."
        }
        elseif ($Batch) {
            $sparkArgs = '--master local[2] --driver-memory 1g --conf spark.sql.shuffle.partitions=4 pyspark-shell'
            & docker @composeArgs run --rm -T --no-deps -e "PYSPARK_SUBMIT_ARGS=$sparkArgs" speed-layer python -m spark.jobs.batch.market_batch --input s3a://fin-sight/bronze --output s3a://fin-sight --run-id $cycleId --publish-mongo
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Batch failed with exit code $LASTEXITCODE. Read the Spark error above."
                if ($Once) { exit 1 }
            }
            else { Write-Host 'VND Gold and MongoDB publication completed.' }
        }
        if ($Once) {
            exit $bronzeExit
        }
        $elapsed = ([DateTime]::UtcNow - $cycleStarted).TotalSeconds
        $delaySeconds = [Math]::Max(1, [int][Math]::Ceiling($IntervalSeconds - $elapsed))
        if ($elapsed -ge $IntervalSeconds) {
            Write-Warning 'This cycle exceeded the interval. The next cycle will run after it; jobs never overlap.'
        }
        Start-Sleep -Seconds $delaySeconds
    } while ($true)
}
finally {
    Pop-Location
}
