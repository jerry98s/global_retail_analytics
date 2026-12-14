<#
.SYNOPSIS
Run the local retail analytics stack or an isolated historical Spark attempt.
.DESCRIPTION
-Task replay is the existing Spark/dbt repeatability check against pending Gold.
-Task historical submits Spark only; it does not reconcile the live inventory
frontier, run dbt, or publish Gold.
.EXAMPLE
.\scripts\local\run_local_stack.ps1 -Task historical -SparkRunMode replay -SparkReplayOfExecutionId original-attempt
.EXAMPLE
.\scripts\local\run_local_stack.ps1 -Task historical -SparkRunMode restate -SparkMode inventory -SparkBusinessDateFrom 2026-11-30 -SparkBusinessDateTo 2026-12-01
#>
param(
    [Parameter(Mandatory = $false)]
    [ValidateSet("up", "topics", "simulate", "flink", "flink-stop", "pos-parquet", "spark", "load-duckdb", "dbt", "quality", "replay", "historical", "all")]
    [string]$Task = "all",
    [Parameter(Mandatory = $false)]
    [ValidateRange(100, 100000)]
    [int]$ClickstreamEventsPerSecond = 3000,
    [Parameter(Mandatory = $false)]
    [ValidateRange(5, 3600)]
    [int]$ClickstreamDurationSeconds = 30,
    [Parameter(Mandatory = $false)]
    [ValidateSet("clickstream", "inventory", "all")]
    [string]$FlinkJob = "all",
    # iceberg = reuse Flink Parquet + local POS Parquet; seed only dim_date/dim_store and reference/*.
    # seeds   = curated CSV bronze/silver fixtures (CI identity scenarios).
    [Parameter(Mandatory = $false)]
    [ValidateSet("iceberg", "seeds")]
    [string]$DbtSource = "iceberg",
    [Parameter(Mandatory = $false)]
    [ValidateRange(30, 600)]
    [int]$IcebergWaitSeconds = 90,
    [Parameter(Mandatory = $false)]
    [int]$PosTransactionCount = 500,
    # POS restatement (same contract as the warehouse DAG's restate_from /
    # restate_to params): inclusive YYYY-MM-DD range. The run keeps the POS
    # files already on disk and rebuilds/audits/publishes exactly those days.
    [Parameter(Mandatory = $false)]
    [string]$RestateFrom = "",
    [Parameter(Mandatory = $false)]
    [string]$RestateTo = "",
    # Days inside the range whose corrected file has no lines (restate_empty_dates).
    # Only these are cleared; any other empty day fails the audit.
    [Parameter(Mandatory = $false)]
    [string[]]$RestateEmptyDates = @(),
    # Row-count gate (same contract as the DAGs' acknowledge_shrink param):
    # owned schema.table names allowed to shrink past the threshold this run.
    [Parameter(Mandatory = $false)]
    [string[]]$AcknowledgeShrink = @(),
    # -Task quality only. One owning DAG's tests, gate and publish, so a
    # blocked marketing run still lets finance publish. Default audits and
    # publishes every scope, which is what -Task all does.
    [Parameter(Mandatory = $false)]
    [ValidateSet("finance", "marketing", "catalog", "all")]
    [string]$Scope = "all",
    # all: clickstream, inventory canonicalization, the Flink export and identity.
    # hourly / inventory match the two Airflow Spark steps. all must not run
    # beside either of those: it writes both exports.
    [Parameter(Mandatory = $false)]
    [ValidateSet("all", "hourly", "inventory")]
    [string]$SparkMode = "all",
    # Inventory partitions whose offsets expired from Kafka before Bronze
    # captured them (the Spark log names them). This run accepts the loss so
    # the cutoff can advance; leave empty otherwise.
    [Parameter(Mandatory = $false)]
    [int[]]$AcknowledgeKafkaLoss = @(),
    # -Task historical only. This submits Spark to an isolated execution
    # directory; -Task replay is the existing Spark/dbt repeatability check.
    [ValidateSet("replay", "restate", "full_rebuild")]
    [string]$SparkRunMode,
    [string]$SparkReplayOfExecutionId,
    [string]$SparkExecutionId,
    [string]$SparkLogicalRunId,
    [string]$SparkLogicalDate,
    [string]$SparkBusinessDateFrom,
    [string]$SparkBusinessDateTo,
    [string]$SparkInventorySnapshotId,
    [string]$SparkInventorySnapshotRef,
    [string]$SparkClickstreamSnapshotId,
    [string]$SparkClickstreamSnapshotRef,
    [string]$SparkGitSha
)

$ErrorActionPreference = "Stop"

# Resolve repo root + compose file paths relative to this script so it can be
# invoked from any cwd (PowerShell ISE, VS Code tasks, CI, scheduled jobs).
# The compose files live under infra/docker/compose/ — see infra/docker/README.md.
$RepoRoot         = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$ComposeDir       = (Resolve-Path (Join-Path $PSScriptRoot '..\..\infra\docker\compose')).Path
$MainCompose      = Join-Path $ComposeDir 'docker-compose.yml'
$DashboardCompose = Join-Path $ComposeDir 'docker-compose.dashboard.yml'
$IcebergHostDir   = Join-Path $RepoRoot '.local\iceberg'
$DbtDir           = Join-Path $RepoRoot 'transformation\dbt_project'
$VenvDir          = Join-Path $RepoRoot '.venv'
$ProjectPython    = Join-Path $VenvDir 'Scripts\python.exe'
$ProjectDbt       = Join-Path $VenvDir 'Scripts\dbt.exe'

function Ensure-ProjectVenv {
    if (-not (Test-Path $ProjectPython)) {
        $uv = Get-Command uv -ErrorAction SilentlyContinue
        if ($uv) {
            Write-Host "Creating .venv via uv sync --group dev ..." -ForegroundColor DarkGray
            Push-Location $RepoRoot
            try {
                & uv sync --group dev
                if ($LASTEXITCODE -ne 0) {
                    throw "uv sync failed with exit code $LASTEXITCODE"
                }
            }
            finally {
                Pop-Location
            }
        } else {
            throw @"
Project virtualenv not found at $VenvDir
Install uv (https://docs.astral.sh/uv/) and run:
  uv sync --group dev
Or create .venv manually and pip install from pyproject.toml [dependency-groups].dev
"@
        }
    }
    if (-not (Test-Path $ProjectPython)) {
        throw "Project Python not found at $ProjectPython after venv setup."
    }
}

function Get-PythonCmd {
    Ensure-ProjectVenv
    return $ProjectPython
}

function Get-DbtCmd {
    Ensure-ProjectVenv
    if (Test-Path $ProjectDbt) {
        return $ProjectDbt
    }
    return $ProjectPython
}

function Invoke-ProjectPython {
    param(
        [Parameter(Mandatory = $true, ValueFromRemainingArguments = $true)]
        [string[]]$Args
    )
    Ensure-ProjectVenv
    Write-Host ">> $ProjectPython $($Args -join ' ')" -ForegroundColor DarkGray
    # Native stderr (tqdm/GE progress) must not abort under $ErrorActionPreference=Stop.
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $ProjectPython @Args
        $code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $prevEap
    }
    if ($code -ne 0) {
        throw "Python command failed with exit code ${code}: $($Args -join ' ')"
    }
}

function Invoke-ProjectDbt {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Args,
        [string]$ExecutionId = ""
    )
    Ensure-ProjectVenv
    $dbtExe = Get-DbtCmd
    Write-Host ">> $dbtExe $($Args -join ' ')" -ForegroundColor DarkGray
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        if ($dbtExe -eq $ProjectPython) {
            & $ProjectPython -m dbt @Args
        } else {
            & $dbtExe @Args
        }
        $code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $prevEap
    }
    if ($ExecutionId) {
        # Parse run_results immediately before the next dbt command overwrites it.
        Invoke-MetadataObserver @(
            'parse-dbt',
            '--backend', 'local',
            '--execution-id', $ExecutionId,
            '--run-results', (Join-Path $DbtDir 'target\run_results.json')
        )
    }
    if ($code -ne 0) {
        throw "dbt command failed with exit code ${code}: $($Args -join ' ')"
    }
}

function Invoke-MetadataObserver {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Args
    )
    # Fail-open: metadata CLI itself exits 0 on write errors.
    # Always use an absolute path — callers often Push-Location into dbt_project.
    $observer = Join-Path $RepoRoot 'scripts\common\metadata_observer.py'
    try {
        Invoke-ProjectPython $observer @Args
    } catch {
        Write-Host "WARNING: metadata observer failed (ignored): $_" -ForegroundColor Yellow
    }
}

function New-LocalExecutionId {
    return [guid]::NewGuid().ToString()
}

function Start-LocalPipelineRun {
    param(
        [Parameter(Mandatory = $true)][string]$ExecutionId,
        [Parameter(Mandatory = $true)][string]$Pipeline
    )
    Invoke-MetadataObserver @(
        'init-local',
        '--backend', 'local',
        '--metadata-duckdb', (Join-Path $DbtDir 'local_metadata.duckdb')
    )
    Invoke-MetadataObserver @(
        'start-run',
        '--backend', 'local',
        '--execution-id', $ExecutionId,
        '--pipeline', $Pipeline,
        '--environment', 'local',
        '--trigger', 'manual'
    )
}

function Finish-LocalPipelineRun {
    param(
        [Parameter(Mandatory = $true)][string]$ExecutionId,
        [Parameter(Mandatory = $true)][ValidateSet('SUCCESS','FAILED')][string]$Status,
        [string]$ErrorText = ""
    )
    $args = @(
        'finish-run',
        '--backend', 'local',
        '--execution-id', $ExecutionId,
        '--status', $Status
    )
    if ($ErrorText) {
        $args += @('--error', $ErrorText)
    }
    Invoke-MetadataObserver $args
    Invoke-MetadataObserver @(
        'record-signals',
        '--backend', 'local',
        '--execution-id', $ExecutionId,
        '--metadata-duckdb', (Join-Path $DbtDir 'local_metadata.duckdb'),
        '--analytics-duckdb', (Join-Path $DbtDir 'local_retail.duckdb'),
        '--iceberg-dir', $IcebergHostDir,
        '--replay-dir', (Join-Path $RepoRoot '.local\replay')
    )
}

function Invoke-LocalFreshness {
    param([Parameter(Mandatory = $true)][string]$ExecutionId)
    Invoke-MetadataObserver @(
        'collect-freshness',
        '--backend', 'local',
        '--execution-id', $ExecutionId,
        '--analytics-duckdb', (Join-Path $DbtDir 'local_retail.duckdb'),
        '--metadata-duckdb', (Join-Path $DbtDir 'local_metadata.duckdb')
    )
}

function Wait-ForKafka {
    param(
        [int]$TimeoutSec = 120
    )
    Write-Host "Waiting for Kafka on 127.0.0.1:9092 ..." -ForegroundColor DarkGray
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $t = Test-NetConnection -ComputerName 127.0.0.1 -Port 9092 -WarningAction SilentlyContinue
            if ($t.TcpTestSucceeded) {
                Start-Sleep -Seconds 3
                Write-Host "Kafka port is open." -ForegroundColor DarkGray
                return
            }
        } catch { }
        Start-Sleep -Seconds 2
    }
    throw "Kafka did not accept TCP connections on 127.0.0.1:9092 within ${TimeoutSec}s. Check: docker compose -f $MainCompose ps, docker compose -f $MainCompose logs kafka"
}

function Invoke-Step {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Name,
        [Parameter(Mandatory = $true)]
        [scriptblock]$Action
    )
    Write-Host "==> $Name" -ForegroundColor Cyan
    & $Action
}

function Invoke-CheckedCommand {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Command
    )
    Write-Host ">> $Command" -ForegroundColor DarkGray
    # Docker writes progress ("Container ... Running") to stderr. Under
    # $ErrorActionPreference = Stop that becomes a terminating error even
    # when the command exits 0, so a rerun against an already-up stack aborts.
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        Invoke-Expression $Command
        $code = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $prevEap
    }
    if ($code -ne 0) {
        throw "Command failed with exit code ${code}: $Command"
    }
}

function Ensure-LocalDbtProfile {
    $Profile = Join-Path $DbtDir 'profiles.yml'
    $ProfileExample = Join-Path $DbtDir 'profiles.yml.example'

    if (-not (Test-Path $Profile)) {
        Copy-Item $ProfileExample $Profile
        Write-Host "Created local dbt profile from profiles.yml.example." -ForegroundColor DarkGray
    }
}

function Ensure-IcebergHostDir {
    if (-not (Test-Path $IcebergHostDir)) {
        New-Item -ItemType Directory -Force -Path $IcebergHostDir | Out-Null
        Write-Host "Created $IcebergHostDir (Flink bind-mount)." -ForegroundColor DarkGray
    }
}

function Wait-ForIcebergParquet {
    param(
        [int]$TimeoutSec = 90,
        [string[]]$RelativeDirs = @(
            'bronze\clickstream_events\data',
            'bronze\inventory_events\data'
        )
    )
    Write-Host "Waiting up to ${TimeoutSec}s for Iceberg Parquet under $IcebergHostDir ..." -ForegroundColor DarkGray
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $ready = $true
        foreach ($rel in $RelativeDirs) {
            $dir = Join-Path $IcebergHostDir $rel
            $hits = @()
            if (Test-Path $dir) {
                $hits = @(Get-ChildItem -Path $dir -Filter '*.parquet' -Recurse -ErrorAction SilentlyContinue)
            }
            if ($hits.Count -eq 0) { $ready = $false; break }
        }
        if ($ready) {
            Write-Host "Iceberg Parquet present." -ForegroundColor DarkGray
            return
        }
        Start-Sleep -Seconds 5
    }
    Write-Host "WARNING: timed out waiting for Iceberg Parquet - dbt load may fail." -ForegroundColor Yellow
}

function Test-PosRestatement {
    return [bool]($RestateFrom -or $RestateTo -or $RestateEmptyDates.Count)
}

# dbt --vars for the pending build and audit, from the same plugin the cloud
# DAG renders (orchestration/airflow/plugins/pos_restatement.py), so range
# validation and the var names cannot drift between local and cloud.
$script:PendingDbtVars = $null
function Get-PendingDbtVars {
    if ($null -eq $script:PendingDbtVars) {
        $env:POS_RESTATE_FROM = $RestateFrom
        $env:POS_RESTATE_TO = $RestateTo
        $env:POS_RESTATE_EMPTY_DATES = ($RestateEmptyDates -join ",")
        try {
            $out = (& (Get-PythonCmd) -c @"
import os, sys
sys.path.insert(0, r'$RepoRoot')
from orchestration.airflow.plugins.pos_restatement import pos_dbt_vars
empty = [d.strip() for d in os.environ.get('POS_RESTATE_EMPTY_DATES', '').split(',') if d.strip()]
try:
    print(pos_dbt_vars({'restate_from': os.environ.get('POS_RESTATE_FROM') or None,
                        'restate_to': os.environ.get('POS_RESTATE_TO') or None,
                        'restate_empty_dates': empty}))
except ValueError as exc:
    print(exc)
    sys.exit(2)
"@)
            if ($LASTEXITCODE -ne 0) {
                throw "Invalid -RestateFrom/-RestateTo/-RestateEmptyDates: $out"
            }
            $script:PendingDbtVars = $out
        }
        finally {
            Remove-Item Env:POS_RESTATE_FROM, Env:POS_RESTATE_TO, Env:POS_RESTATE_EMPTY_DATES -ErrorAction SilentlyContinue
        }
    }
    return $script:PendingDbtVars
}

# Same publish gate as each owning DAG's row_count_reconciliation task (shared
# plugin code), one baseline per scope; baselines are saved only after publish.
$RowCountGateState = Join-Path $RepoRoot '.local\row_count_gate.json'
function Invoke-RowCountGateLocal {
    param([string]$Scope = "all")
    $gateArgs = @(
        'scripts/local/row_count_gate.py', 'audit',
        '--duckdb', (Join-Path $DbtDir 'local_retail.duckdb'),
        '--state', $RowCountGateState
    )
    if ($Scope -ne "all") { $gateArgs += @('--scope', $Scope) }
    foreach ($table in $AcknowledgeShrink) { $gateArgs += @('--acknowledge-shrink', $table) }
    Invoke-ProjectPython @gateArgs
}

function Get-ScopeTestArgs {
    param([Parameter(Mandatory = $true)][string]$Scope)
    $spec = & (Get-PythonCmd) -c @"
import json, sys
sys.path.insert(0, r'$RepoRoot')
from orchestration.airflow.plugins.dbt_selectors import quality_selection
print(json.dumps(quality_selection('$Scope')))
"@
    if ($LASTEXITCODE -ne 0) { throw "Could not resolve the dbt selection for $Scope" }
    $parsed = $spec | ConvertFrom-Json
    $testArgs = @('--select', [string]$parsed.select, '--indirect-selection', 'buildable')
    $exclude = @($parsed.exclude) | Where-Object { $_ }
    if ($exclude) { $testArgs += @('--exclude') + $exclude }
    return $testArgs
}

function Save-RowCountBaselineLocal {
    Invoke-ProjectPython scripts/local/row_count_gate.py save --state $RowCountGateState
}

function Get-PosPartitionDates {
    # Same date list the warehouse DAG registers, so a restatement extracts
    # exactly the delivered days and a normal run extracts today.
    $env:POS_RESTATE_FROM = $RestateFrom
    $env:POS_RESTATE_TO = $RestateTo
    $env:POS_RESTATE_EMPTY_DATES = ($RestateEmptyDates -join ",")
    try {
        $out = & (Get-PythonCmd) -c @"
import os, sys
from datetime import date
sys.path.insert(0, r'$RepoRoot')
from orchestration.airflow.plugins.pos_restatement import is_restatement, pos_partition_dates
empty = [d.strip() for d in os.environ.get('POS_RESTATE_EMPTY_DATES', '').split(',') if d.strip()]
params = {'restate_from': os.environ.get('POS_RESTATE_FROM') or None,
          'restate_to': os.environ.get('POS_RESTATE_TO') or None,
          'restate_empty_dates': empty}
try:
    is_restatement(params)
    print(','.join(pos_partition_dates(params, date.today().isoformat())))
except ValueError as exc:
    print(exc)
    sys.exit(2)
"@
        if ($LASTEXITCODE -ne 0) {
            throw "Invalid -RestateFrom/-RestateTo/-RestateEmptyDates: $out"
        }
        return @($out.Split(',') | Where-Object { $_ })
    }
    finally {
        Remove-Item Env:POS_RESTATE_FROM, Env:POS_RESTATE_TO, Env:POS_RESTATE_EMPTY_DATES -ErrorAction SilentlyContinue
    }
}

function Invoke-PosLoyaltyExtractLocal {
    param([Parameter(Mandatory = $true)][string[]]$Dates, [string]$SalesDigest)
    $extractArgs = @(
        '-m', 'ingestion.batch.extract_pos_loyalty_ids',
        '--pos-dir', (Join-Path $IcebergHostDir 'bronze\pos_transactions'),
        '--returns-dir', (Join-Path $IcebergHostDir 'bronze\pos_returns'),
        '--output-dir', (Join-Path $IcebergHostDir 'bronze\pos_loyalty_ids'),
        '--dates', ($Dates -join ',')
    )
    if ($SalesDigest) {
        $extractArgs += @('--expected-sales-digest', $SalesDigest)
    }
    Invoke-ProjectPython @extractArgs
}

function Invoke-PosParquetLocal {
    $dates = @(Get-PosPartitionDates)
    $outDir = Join-Path $IcebergHostDir 'bronze\pos_transactions'
    $salesDigest = ''
    if (Test-PosRestatement) {
        Write-Host "Restatement $RestateFrom..$RestateTo`: keeping POS files on disk (no generator)." -ForegroundColor Yellow
    } else {
        $txnDate = $dates[0]
        Invoke-ProjectPython -m ingestion.batch.generate_pos_parquet `
            --date $txnDate `
            --output-dir $outDir `
            --transaction-count $PosTransactionCount
        $salesDigest = Invoke-ProjectPython -m spark.identity_resolution.pos_loyalty `
            --sales $outDir --print-sales-digest
        Invoke-ProjectPython -m ingestion.batch.generate_pos_returns_parquet `
            --date $txnDate `
            --pos-dir $outDir `
            --output-dir (Join-Path $IcebergHostDir 'bronze\pos_returns')
    }
    Invoke-PosLoyaltyExtractLocal -Dates $dates -SalesDigest $salesDigest
}

function Invoke-LoadDuckdb {
    # A restatement clears its days from pending fact_returns, so every restated
    # day must have a delivered returns file before anything is loaded.
    $restateArgs = @()
    if ($RestateFrom -and $RestateTo) {
        $restateArgs = @('--restate-from', $RestateFrom, '--restate-to', $RestateTo)
    }
    $loadArgs = @(
        '-m', 'scripts.local.load_iceberg_to_duckdb',
        '--iceberg-dir', $IcebergHostDir,
        '--duckdb', (Join-Path $DbtDir 'local_retail.duckdb'),
        '--require-pos-publication'
    ) + $restateArgs
    Invoke-ProjectPython @loadArgs
}

# ADR-010: use the same job as EMR, in the local Spark image.
function Invoke-SparkContainerLocal {
    param([hashtable]$SparkEnvironment)

    $previous = @{}
    $dockerArgs = @('compose', '-f', $MainCompose, '--profile', 'spark', 'run', '--rm', '--build', '--no-deps')
    $prevEap = $ErrorActionPreference
    try {
        foreach ($name in $SparkEnvironment.Keys) {
            # Only pass variable names on the native command line. In PowerShell
            # 5.1, quote-bearing values do not reliably survive native argv.
            if ($SparkEnvironment[$name]) {
                $previous[$name] = [Environment]::GetEnvironmentVariable($name)
                [Environment]::SetEnvironmentVariable($name, $SparkEnvironment[$name])
                $dockerArgs += @('-e', $name)
            } else {
                # Override inherited Compose defaults, including values from .env.
                $dockerArgs += @('-e', "${name}=")
            }
        }
        Write-Host ">> docker compose --profile spark run --rm --build --no-deps spark-identity" -ForegroundColor DarkGray
        $ErrorActionPreference = 'Continue'
        & docker @dockerArgs spark-identity
        if ($LASTEXITCODE -ne 0) {
            throw "Spark container exited with code $LASTEXITCODE."
        }
    }
    finally {
        $ErrorActionPreference = $prevEap
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name, $previous[$name])
        }
    }
}

function Get-SparkEnvironment {
    param([string]$RunMode)
    return @{
        SPARK_MODE = $SparkMode
        SPARK_RUN_MODE = $RunMode
        SPARK_REPLAY_OF_EXECUTION_ID = $SparkReplayOfExecutionId
        SPARK_EXECUTION_ID = $SparkExecutionId
        SPARK_LOGICAL_RUN_ID = $SparkLogicalRunId
        SPARK_LOGICAL_DATE = $SparkLogicalDate
        SPARK_BUSINESS_DATE_FROM = $SparkBusinessDateFrom
        SPARK_BUSINESS_DATE_TO = $SparkBusinessDateTo
        SPARK_INVENTORY_SNAPSHOT_ID = $SparkInventorySnapshotId
        SPARK_INVENTORY_SNAPSHOT_REF = $SparkInventorySnapshotRef
        SPARK_CLICKSTREAM_SNAPSHOT_ID = $SparkClickstreamSnapshotId
        SPARK_CLICKSTREAM_SNAPSHOT_REF = $SparkClickstreamSnapshotRef
        SPARK_GIT_SHA = $SparkGitSha
        KAFKA_BOOTSTRAP_SERVERS = 'kafka:29092'
        ACKNOWLEDGE_KAFKA_LOSS = ($AcknowledgeKafkaLoss -join ',')
    }
}

function Invoke-SparkIdentityLocal {
    Ensure-IcebergHostDir
    if ($SparkMode -ne 'hourly') {
        Invoke-ProjectPython -c @"
from pathlib import Path
import duckdb
from orchestration.airflow.plugins.inventory_frontier import local_store, reconcile_from_live

database = Path(r'$(Join-Path $DbtDir 'local_retail.duckdb')')
read, write = local_store(Path(r'$(Join-Path $IcebergHostDir 'consumer_current')'))
con = duckdb.connect(str(database), read_only=True) if database.is_file() else None
try:
    print(reconcile_from_live(con, 'duckdb', read, write))
finally:
    if con is not None:
        con.close()
"@
    }
    $checkpointDir = Join-Path $RepoRoot '.local\spark-identity-checkpoints'
    New-Item -ItemType Directory -Force -Path $checkpointDir | Out-Null
    Invoke-SparkContainerLocal (Get-SparkEnvironment -RunMode scheduled)
}

# Views over Gold. Never WAP-published (only tables are), so they are built after
# the swap, against the freshly published live tables.
$WapServingModels = @('customer_360_view', 'customer_360_serving', 'inventory_current_position')

# ADR-009 step 1: clone live Gold into the *_pending schemas before dbt runs.
# Without the clone the pending relations start empty, dbt's is_incremental() is
# false, and every mart takes its full-refresh branch — which rebuilds
# marketing.dim_product as current-only rows and destroys SCD2 history on publish.
function Invoke-WapCloneLocal {
    Invoke-ProjectPython -c @"
import sys
from pathlib import Path
sys.path.insert(0, str(Path(r'$RepoRoot')))
import duckdb
from orchestration.airflow.plugins.wap_publish import WAP_TABLES, clone_live_to_pending

con = duckdb.connect(r'$(Join-Path $DbtDir 'local_retail.duckdb')')
try:
    for schema in {s for s, _ in WAP_TABLES}:
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {schema}')
    result = clone_live_to_pending(con, WAP_TABLES, dialect='duckdb')
    print('WAP cloned:', result['cloned'])
    print('WAP clone skipped (no live table yet):', result['skipped'])
finally:
    con.close()
"@
}

# Catalog DAG publishes dim_product before the warehouse DAG reads it via
# wap_live_ref. Local `-Task dbt` builds both in one process, so a cold
# DuckDB has no live marketing.dim_product. Build the pending SCD2 table
# first (parents included: on a cold DuckDB the staging/intermediate views do
# not exist yet), then copy it to live once so finance facts can join (same
# as a prior catalog publish). Later runs clone live -> pending as usual.
function Invoke-WapBootstrapLiveDimProduct {
    param([string]$ExecutionId = "")
    Push-Location $DbtDir
    try {
        Invoke-ProjectDbt @(
            'run', '--profiles-dir', '.', '--target', 'local',
            '--vars', '{"wap_phase": "pending"}',
            '--select', '+dim_product'
        ) -ExecutionId $ExecutionId
    }
    finally {
        Pop-Location
    }
    Invoke-ProjectPython scripts/local/bootstrap_live_dim_product.py `
        --duckdb (Join-Path $DbtDir 'local_retail.duckdb')
}

# ADR-009 step 3: promote the audited pending Gold marts into live schemas in
# local_retail.duckdb, reusing the shared table list + swap from the Airflow
# plugin so local and cloud stay aligned. Then build the C360 views against the
# freshly published live tables.
function Invoke-WapPublishLocal {
    param([string]$Scope = "all")
    Invoke-ProjectPython -c @"
import sys
from pathlib import Path
sys.path.insert(0, str(Path(r'$RepoRoot')))
import duckdb
from orchestration.airflow.plugins.wap_publish import WAP_SCOPES, WAP_TABLES, publish_gold

scope = '$Scope'
tables = WAP_TABLES if scope == 'all' else WAP_SCOPES[scope]
con = duckdb.connect(r'$(Join-Path $DbtDir 'local_retail.duckdb')')
try:
    for schema in {s for s, _ in tables}:
        con.execute(f'CREATE SCHEMA IF NOT EXISTS {schema}')
    result = publish_gold(
        con, tables, dialect='duckdb', allow_untracked_spark='$DbtSource' == 'seeds',
    )
    print('WAP published:', result['published'])
    if ('control', 'inventory_publication') in tables:
        from orchestration.airflow.plugins.inventory_frontier import (
            local_store, reconcile_from_live,
        )
        read, write = local_store(Path(r'$(Join-Path $IcebergHostDir 'consumer_current')'))
        print(reconcile_from_live(con, 'duckdb', read, write))
finally:
    con.close()
"@
    $servingModels = switch ($Scope) {
        "finance" { 'inventory_current_position' }
        "marketing" { 'customer_360_view'; 'customer_360_serving' }
    }
    if ($Scope -eq "all") { $servingModels = $WapServingModels }
    if (-not $servingModels) { return }
    Push-Location $DbtDir
    try {
        Invoke-ProjectDbt (@(
            'build', '--profiles-dir', '.', '--target', 'local', '--select'
        ) + $servingModels)
    }
    finally {
        Pop-Location
    }
}

# The finance release is now live when the marketing candidate is refreshed.
# Other marketing candidates are already in pending from -Task dbt.
function Invoke-AuditAndPublishLocal {
    param([string]$Scope, [string]$ExecutionId)
    Ensure-LocalDbtProfile
    $scopes = if ($Scope -eq "all") { @('finance', 'marketing', 'catalog') } else { @($Scope) }
    foreach ($publishScope in $scopes) {
        Push-Location $DbtDir
        try {
            $vars = Get-PendingDbtVars
            if ($publishScope -eq "marketing") {
                Invoke-ProjectDbt @(
                    'run', '--profiles-dir', '.', '--target', 'local', '--vars', $vars,
                    '--select', 'int_customer_financial_activity', 'int_rfm_scoring',
                    'dim_customer', 'customer_segments', 'customer_360_publication'
                ) -ExecutionId $ExecutionId
            }
            $testArgs = @('test', '--profiles-dir', '.', '--target', 'local', '--vars', $vars)
            $testArgs += Get-ScopeTestArgs -Scope $publishScope
            Invoke-ProjectDbt $testArgs -ExecutionId $ExecutionId
        }
        finally {
            Pop-Location
        }
        Invoke-RowCountGateLocal -Scope $publishScope
        Invoke-WapPublishLocal -Scope $publishScope
        Save-RowCountBaselineLocal
    }
}

function Invoke-DbtIceberg {
    param([string]$ExecutionId = "")
    $null = Get-PendingDbtVars
    Ensure-LocalDbtProfile
    Ensure-IcebergHostDir
    # Consume the POS delivery Spark used, including when this step starts after midnight.
    Invoke-Step "Load Iceberg + POS Parquet into DuckDB" {
        Invoke-LoadDuckdb
    }
    if ($ExecutionId) {
        Invoke-LocalFreshness -ExecutionId $ExecutionId
    }
    Push-Location $DbtDir
    try {
        Invoke-ProjectDbt @('deps', '--profiles-dir', '.', '--target', 'local') -ExecutionId $ExecutionId
        # Only reference data - stream + POS tables already loaded from Parquet.
        # Spark canonical events + identity exports are required by the loader.
        # Fixture inputs are only allowed in the explicit -DbtSource seeds mode.
        Invoke-ProjectDbt @(
            'seed', '--profiles-dir', '.', '--target', 'local',
            '--select', 'dim_date', 'dim_store', 'product_master', 'inventory_opening_balance'
        ) -ExecutionId $ExecutionId
    }
    finally {
        Pop-Location
    }
    Invoke-Step "WAP clone live Gold -> pending" {
        Invoke-WapCloneLocal
    }
    Invoke-Step "WAP first-run live dim_product (catalog before warehouse)" {
        Invoke-WapBootstrapLiveDimProduct -ExecutionId $ExecutionId
    }
    Push-Location $DbtDir
    try {
        # ADR-009: build Gold mart tables into the *_pending clones; publish comes
        # after the quality audits in the dbt/quality/all tasks. The C360 views
        # are excluded — they are built post-publish against live.
        Invoke-ProjectDbt (@(
            'run', '--profiles-dir', '.', '--target', 'local',
            '--vars', (Get-PendingDbtVars), '--exclude'
        ) + $WapServingModels) -ExecutionId $ExecutionId
    }
    finally {
        Pop-Location
    }
    if ($ExecutionId) {
        Invoke-LocalFreshness -ExecutionId $ExecutionId
    }
}

function Invoke-DbtSeeds {
    param([string]$ExecutionId = "")
    if (Test-PosRestatement) {
        throw "-RestateFrom/-RestateTo need -DbtSource iceberg (seeds mode rebuilds from scratch)."
    }
    Ensure-LocalDbtProfile
    $duckDb = Join-Path $DbtDir 'local_retail.duckdb'
    if (Test-Path $duckDb) {
        Remove-Item $duckDb -Force
        Write-Host "Removed $duckDb for clean CSV seed load." -ForegroundColor DarkGray
    }
    Push-Location $DbtDir
    try {
        Invoke-ProjectDbt @('deps', '--profiles-dir', '.', '--target', 'local') -ExecutionId $ExecutionId
        Invoke-ProjectDbt @('seed', '--profiles-dir', '.', '--target', 'local') -ExecutionId $ExecutionId
    }
    finally {
        Pop-Location
    }
    # Fixture mode starts from a deleted DuckDB file, so there is no live Gold to
    # clone — every table is skipped and dbt performs its initial load. The step
    # still runs so both modes follow the identical clone/write/audit/publish path.
    Invoke-Step "WAP clone live Gold -> pending" {
        Invoke-WapCloneLocal
    }
    Invoke-Step "WAP first-run live dim_product (catalog before warehouse)" {
        Invoke-WapBootstrapLiveDimProduct -ExecutionId $ExecutionId
    }
    Push-Location $DbtDir
    try {
        # ADR-009: build Gold mart tables into the *_pending clones; C360 views
        # are built post-publish against live.
        Invoke-ProjectDbt (@(
            'run', '--profiles-dir', '.', '--target', 'local',
            '--vars', '{"wap_phase": "pending"}', '--exclude'
        ) + $WapServingModels) -ExecutionId $ExecutionId
    }
    finally {
        Pop-Location
    }
    if ($ExecutionId) {
        Invoke-LocalFreshness -ExecutionId $ExecutionId
    }
}

Push-Location $RepoRoot
try {
    if ($Scope -ne "all" -and $Task -ne "quality") {
        throw "-Scope is only valid with -Task quality."
    }
    if ($Task -ne "historical") {
        $historicalOptions = $PSBoundParameters.Keys | Where-Object { $_ -like 'Spark*' -and $_ -ne 'SparkMode' }
        if ($historicalOptions) {
            throw "-$($historicalOptions -join ', -') requires -Task historical."
        }
    }
    switch ($Task) {
        "up" {
            Ensure-IcebergHostDir
            Invoke-Step "Starting local Kafka stack" {
                Invoke-CheckedCommand "docker compose -f $MainCompose up -d"
            }
            Wait-ForKafka
        }
        "topics" {
            Wait-ForKafka
            Invoke-Step "Creating Kafka topics" {
                if (-not $env:KAFKA_BOOTSTRAP_SERVERS) {
                    $env:KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
                }
                Invoke-ProjectPython ingestion/kafka/topics.py
            }
        }
        "simulate" {
            # POS is batch, not streamed: the pos-parquet task
            # writes Parquet to .local/iceberg/bronze/pos_transactions (the same
            # mechanism as cloud --output-s3). No Flink job consumes a POS Kafka
            # topic, so a POS stream producer here would emit into a void.
            Invoke-Step "Running inventory producer" {
                # 90s spans >1 local silver window; with 5s local watermark delay
                # at least one tumble can close before the post-simulate wait.
                Invoke-ProjectPython -m ingestion.kafka.producer_sim.inventory_producer --duration 90
            }
            Invoke-Step "Running clickstream producer" {
                $code = "from ingestion.kafka.producer_sim.clickstream_producer import run_producer; run_producer(events_per_second=$ClickstreamEventsPerSecond, duration_seconds=$ClickstreamDurationSeconds)"
                Invoke-ProjectPython -c $code
            }
        }
        "flink" {
            Ensure-IcebergHostDir
            Invoke-Step "Building/starting local Flink cluster" {
                Invoke-CheckedCommand "docker compose -f $MainCompose up -d --build flink-jobmanager flink-taskmanager"
            }
            Invoke-Step "Preparing local Flink volumes" {
                Invoke-CheckedCommand "docker compose -f $MainCompose exec -T -u root flink-jobmanager chown -R flink:flink /tmp/flink-checkpoints /tmp/iceberg"
            }
            Invoke-Step "Waiting for Flink JobManager REST" {
                $deadline = (Get-Date).AddMinutes(2)
                while ((Get-Date) -lt $deadline) {
                    try {
                        $resp = Invoke-WebRequest -UseBasicParsing -Uri "http://localhost:8082/overview" -TimeoutSec 3
                        if ($resp.StatusCode -eq 200) { break }
                    } catch { Start-Sleep -Seconds 3 }
                }
            }
            $PyFiles = @(
                '/opt/streaming/flink_jobs/_config.py',
                '/opt/streaming/flink_jobs/raw_bronze.py',
                '/opt/streaming/flink_jobs/event_types.py',
                '/opt/streaming/flink_jobs/lake_names.py',
                '/opt/inventory-contract/event_contract.py'
            ) -join ','
            $submit = {
                param([string]$entry, [string]$jobName, [string]$pyFiles)
                Write-Host ">> Submitting $jobName" -ForegroundColor DarkGray
                Invoke-CheckedCommand "docker compose -f $MainCompose exec -T flink-jobmanager flink run -d -pyexec /usr/bin/python3 -pyclientexec /usr/bin/python3 -pyfs $pyFiles -py /opt/streaming/flink_jobs/$entry"
            }
            Invoke-Step "Submitting Flink jobs" {
                if ($FlinkJob -in @("clickstream","all")) {
                    & $submit "clickstream_bronze_job.py" "clickstream-bronze" $PyFiles
                }
                if ($FlinkJob -in @("inventory","all")) {
                    & $submit "inventory_bronze_job.py" "inventory-bronze" $PyFiles
                    & $submit "inventory_silver_job.py" "inventory-hourly" $PyFiles
                }
            }
            # The chown above runs before submission, but the jobs create the
            # Iceberg table dirs only once they start — and those come back
            # root-owned on Docker Desktop bind mounts, which makes every
            # checkpoint commit fail with Permission denied on a fresh clone.
            # Re-chown after submission, waiting for the dirs to appear first.
            Invoke-Step "Aligning Iceberg dir ownership post-submit" {
                $deadline = (Get-Date).AddSeconds(90)
                do {
                    Start-Sleep -Seconds 10
                    docker compose -f $MainCompose exec -T -u root flink-jobmanager chown -R flink:flink /tmp/iceberg 2>$null | Out-Null
                    $leftover = docker compose -f $MainCompose exec -T flink-jobmanager find /tmp/iceberg -user root -print -quit 2>$null
                } while ($leftover -and (Get-Date) -lt $deadline)
                if ($leftover) {
                    Write-Host "WARNING: $leftover still root-owned; Iceberg commits may fail (Permission denied)." -ForegroundColor Yellow
                }
            }
            Write-Host ""
            Write-Host "Flink Web UI:  http://localhost:8082" -ForegroundColor Yellow
            Write-Host "Iceberg host:  $IcebergHostDir" -ForegroundColor Yellow
            Write-Host "Sources use group-offsets: a new group reads from the start, a restart resumes." -ForegroundColor Yellow
        }
        "flink-stop" {
            Invoke-Step "Cancelling running Flink jobs and stopping cluster" {
                try {
                    $jobs = docker compose -f $MainCompose exec -T flink-jobmanager flink list -r 2>$null
                    $jobs | Where-Object { $_ -match "^\d{2}\.\d{2}\.\d{4}.*\(" } | ForEach-Object {
                        if ($_ -match ":\s+([0-9a-f]{32})\s+:") {
                            $id = $Matches[1]
                            Write-Host ">> cancelling $id"
                            Invoke-Expression "docker compose -f $MainCompose exec -T flink-jobmanager flink cancel $id"
                        }
                    }
                } catch { Write-Host "No running jobs or jobmanager not reachable." }
                Invoke-CheckedCommand "docker compose -f $MainCompose stop flink-taskmanager flink-jobmanager"
            }
        }
        "pos-parquet" {
            Ensure-IcebergHostDir
            Invoke-Step "Generate local POS bronze Parquet" {
                Invoke-PosParquetLocal
            }
        }
        "spark" {
            Invoke-Step "Spark identity resolution (Docker Spark 3.4.1)" {
                Invoke-SparkIdentityLocal
            }
        }
        "historical" {
            if (-not $SparkRunMode) {
                throw "-Task historical requires -SparkRunMode replay, restate, or full_rebuild."
            }
            if ($AcknowledgeKafkaLoss -or $PSBoundParameters.ContainsKey('DbtSource') -or
                $RestateFrom -or $RestateTo -or $RestateEmptyDates) {
                throw "-Task historical does not use dbt, POS restatement options, or live Kafka loss acknowledgments."
            }
            Invoke-Step "Isolated Spark $SparkRunMode ($SparkMode); no dbt or publish" {
                Invoke-SparkContainerLocal (Get-SparkEnvironment -RunMode $SparkRunMode)
            }
        }
        "load-duckdb" {
            Ensure-IcebergHostDir
            Invoke-Step "Load Iceberg warehouse into DuckDB" {
                Invoke-LoadDuckdb
            }
        }
        "dbt" {
            $execId = New-LocalExecutionId
            $pipelineStatus = "SUCCESS"
            $pipelineError = ""
            try {
                Start-LocalPipelineRun -ExecutionId $execId -Pipeline "local_dbt"
                if ($DbtSource -eq "iceberg") {
                    Invoke-Step "dbt local (Iceberg Parquet + dim seeds)" {
                        Invoke-DbtIceberg -ExecutionId $execId
                    }
                } else {
                    Invoke-Step "dbt local (CSV seeds fixture mode)" {
                        Invoke-DbtSeeds -ExecutionId $execId
                    }
                }
            } catch {
                $pipelineStatus = "FAILED"
                $pipelineError = "$_"
                throw
            } finally {
                Finish-LocalPipelineRun -ExecutionId $execId -Status $pipelineStatus -ErrorText $pipelineError
                Write-Host "Metadata execution_id: $execId" -ForegroundColor DarkGray
            }
        }
        # Repeatability check (distinct from -Task historical -SparkRunMode replay):
        # scheduled Spark + dbt twice, fingerprinting pending Gold each time.
        # Does not publish Gold. Keep producers idle and use the same date.
        "replay" {
            if ($DbtSource -ne "iceberg" -or (Test-PosRestatement)) {
                throw "-Task replay needs -DbtSource iceberg and no restatement range."
            }
            $replayDir = Join-Path $RepoRoot '.local\replay'
            # Both passes consume the POS deliveries already on disk.
            foreach ($pass in @('first', 'second')) {
                & $PSCommandPath -Task spark
                & $PSCommandPath -Task dbt
                Invoke-Step "Fingerprint pending Gold ($pass run)" {
                    Invoke-ProjectPython scripts/local/replay_check.py snapshot `
                        --out (Join-Path $replayDir "$pass.json")
                }
            }
            Invoke-Step "Compare replay fingerprints" {
                Invoke-ProjectPython scripts/local/replay_check.py compare `
                    (Join-Path $replayDir 'first.json') (Join-Path $replayDir 'second.json')
            }
            Invoke-Step "Customer 360 checks (pending Gold)" {
                Invoke-ProjectPython tests/integration/verify_customer_360.py --pending
            }
        }
        "quality" {
            $execId = New-LocalExecutionId
            $pipelineStatus = "SUCCESS"
            $pipelineError = ""
            try {
                Start-LocalPipelineRun -ExecutionId $execId -Pipeline "local_quality"
                Invoke-Step "Audit and publish pending Gold (scope $Scope)" {
                    Invoke-AuditAndPublishLocal -Scope $Scope -ExecutionId $execId
                }
                # Mirrors the cloud quality_hourly_ge_checkpoint DAG: Silver
                # event contract checks. Gold is gated by the dbt tests above.
                Invoke-Step "Running Great Expectations Silver event checks (DuckDB)" {
                    Invoke-ProjectPython scripts/local/run_ge_local.py `
                        --duckdb (Join-Path $DbtDir 'local_retail.duckdb') `
                        --execution-id $execId `
                        --metadata-duckdb (Join-Path $DbtDir 'local_metadata.duckdb')
                }
                Invoke-LocalFreshness -ExecutionId $execId
                Invoke-Step "Running offline pytest suite" {
                    Invoke-ProjectPython -m pytest tests/unit -q
                }
            } catch {
                $pipelineStatus = "FAILED"
                $pipelineError = "$_"
                throw
            } finally {
                Finish-LocalPipelineRun -ExecutionId $execId -Status $pipelineStatus -ErrorText $pipelineError
                Write-Host "Metadata execution_id: $execId" -ForegroundColor DarkGray
            }
        }
        "all" {
            $execId = New-LocalExecutionId
            $pipelineStatus = "SUCCESS"
            $pipelineError = ""
            try {
                Start-LocalPipelineRun -ExecutionId $execId -Pipeline "local_e2e"
                & $PSCommandPath -Task up
                & $PSCommandPath -Task topics
                & $PSCommandPath -Task flink -FlinkJob $FlinkJob
                & $PSCommandPath -Task simulate -ClickstreamEventsPerSecond $ClickstreamEventsPerSecond -ClickstreamDurationSeconds $ClickstreamDurationSeconds
                Wait-ForIcebergParquet -TimeoutSec $IcebergWaitSeconds
                # Allow silver 1-minute windows + idle timeout to close after produce stops.
                Write-Host "Waiting 75s for silver windows / checkpoints ..." -ForegroundColor DarkGray
                Start-Sleep -Seconds 75
                if ($DbtSource -eq "iceberg") {
                    & $PSCommandPath -Task pos-parquet -RestateFrom $RestateFrom -RestateTo $RestateTo `
                        -RestateEmptyDates $RestateEmptyDates -PosTransactionCount $PosTransactionCount
                    & $PSCommandPath -Task spark
                    Invoke-Step "dbt local (Iceberg Parquet + dim seeds)" {
                        Invoke-DbtIceberg -ExecutionId $execId
                    }
                } else {
                    Invoke-Step "dbt local (CSV seeds fixture mode)" {
                        Invoke-DbtSeeds -ExecutionId $execId
                    }
                }
                Invoke-Step "Audit and publish each Gold scope" {
                    Invoke-AuditAndPublishLocal -Scope "all" -ExecutionId $execId
                }
                Invoke-Step "Running Great Expectations Silver event checks (DuckDB)" {
                    Invoke-ProjectPython scripts/local/run_ge_local.py `
                        --duckdb (Join-Path $DbtDir 'local_retail.duckdb') `
                        --execution-id $execId `
                        --metadata-duckdb (Join-Path $DbtDir 'local_metadata.duckdb')
                }
                Invoke-LocalFreshness -ExecutionId $execId
                Invoke-Step "Running offline pytest suite" {
                    Invoke-ProjectPython -m pytest tests/unit -q
                }
            } catch {
                $pipelineStatus = "FAILED"
                $pipelineError = "$_"
                throw
            } finally {
                Finish-LocalPipelineRun -ExecutionId $execId -Status $pipelineStatus -ErrorText $pipelineError
                Write-Host "Metadata execution_id: $execId (local_metadata.duckdb)" -ForegroundColor Yellow
            }
        }
    }
}
finally {
    Pop-Location
}

Write-Host "Completed task: $Task" -ForegroundColor Green
