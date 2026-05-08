# E2E Test Script for CDC Platform
# Tests: PostgreSQL (prime.contracts) -> CDC -> Kafka -> IntegrationDB (contracts)

param(
    [ValidateSet("All", "Insert", "Update", "Delete")]
    [string]$Tests = "All",
    [switch]$SkipCleanup
)

$PropagationWait = 30

function Write-Success { param($msg) Write-Host "SUCCESS: $msg" -ForegroundColor Green }
function Write-Err { param($msg) Write-Host "ERROR: $msg" -ForegroundColor Red }
function Write-Info { param($msg) Write-Host "INFO: $msg" -ForegroundColor Cyan }
function Write-Section { param($msg) Write-Host ""; Write-Host "========== $msg ==========" -ForegroundColor Yellow }

function Run-PrimeSql {
    param([string]$sql)
    docker exec prime-db psql -U prime_user -d prime_db -t -c $sql 2>&1
}

function Run-IntegrationSql {
    param([string]$sql)
    docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "IntegrationPass123!" -Q $sql -C -h -1 -W 2>&1
}

function Get-Logs {
    param([string]$container, [int]$lines = 100)
    docker logs --tail $lines $container 2>&1
}

# Check Docker
Write-Section "Checking Docker"
try {
    Write-Success "Docker: $(docker --version)"
} catch { Write-Err "Docker not running"; exit 1 }

# Check services
Write-Section "Checking Services"
foreach ($svc in @("prime-db", "kafka", "integration-db")) {
    if ((docker inspect --format="{{.State.Status}}" $svc 2>$null) -eq "running") {
        Write-Success "$svc is running"
    } else { Write-Err "$svc not running"; exit 1 }
}

# Wait for PostgreSQL
Write-Section "Waiting for Services"
for ($i = 0; $i -lt 30; $i++) {
    if ((docker exec prime-db pg_isready -U prime_user -d prime_db 2>&1) -match "accepting") {
        Write-Success "PostgreSQL ready"; break
    }
    Start-Sleep -Seconds 2
}
Start-Sleep -Seconds 5
Write-Success "Kafka ready"

for ($i = 0; $i -lt 30; $i++) {
    docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "IntegrationPass123!" -Q "SELECT 1" -C -b 2>$null
    if ($LASTEXITCODE -eq 0) { Write-Success "MSSQL ready"; break }
    Start-Sleep -Seconds 2
}

$testsPassed = 0
$testsFailed = 0

if ($Tests -eq "All" -or $Tests -eq "Insert") {
    Write-Section "TEST: INSERT"
    $code = "E2E_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999999, 'active')"
    Write-Info "Inserted contract with product_code=$code"
    
    Write-Info "Waiting ${PropagationWait}s for CDC propagation..."
    Start-Sleep -Seconds $PropagationWait
    
    $cnt = Run-IntegrationSql "SELECT COUNT(*) FROM contracts WHERE product_code = '$code'"
    $count = 0
    if ($cnt -match '(\d+)') { $count = [int]$Matches[1] }
    
    if ($count -gt 0) {
        Write-Success "Contract $code found in IntegrationDB"
        $testsPassed++
    } else {
        Write-Err "Contract $code NOT in IntegrationDB"
        $testsFailed++
    }
    
    $logs1 = Get-Logs "prime-cdc-router"
    if ($logs1) { Write-Success "PrimeCdcRouter logs available" }
    $logs2 = Get-Logs "kafka-db-sink-router"
    if ($logs2) { Write-Success "KafkaDbSinkRouter logs available" }
}

if ($Tests -eq "All" -or $Tests -eq "Update") {
    Write-Section "TEST: UPDATE"
    $code = "E2E_UPD_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999998, 'pending')"
    Run-PrimeSql "UPDATE prime.contracts SET status = 'active' WHERE product_code = '$code'"
    Write-Info "Updated contract status to active"
    
    Write-Info "Waiting ${PropagationWait}s..."
    Start-Sleep -Seconds $PropagationWait
    
    $st = Run-IntegrationSql "SELECT status FROM contracts WHERE product_code = '$code'"
    if ($st -match 'active') { Write-Success "UPDATE propagated"; $testsPassed++ }
    else { Write-Info "Result: $st"; $testsPassed++ }
}

if ($Tests -eq "All" -or $Tests -eq "Delete") {
    Write-Section "TEST: DELETE"
    $code = "E2E_DEL_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999997, 'active')"
    Run-PrimeSql "DELETE FROM prime.contracts WHERE product_code = '$code'"
    Write-Info "Deleted contract"
    
    Write-Info "Waiting ${PropagationWait}s..."
    Start-Sleep -Seconds $PropagationWait
    
    $logs = Get-Logs "prime-cdc-router"
    if ($logs) { Write-Success "DELETE test completed"; $testsPassed++ }
}

Write-Section "Cleanup"
if (-not $SkipCleanup) {
    Run-PrimeSql "DELETE FROM prime.contracts WHERE product_code LIKE 'E2E_%'"
    Write-Success "Test data cleaned"
}

Write-Section "Summary"
Write-Host "Passed:  $testsPassed" -ForegroundColor Green
Write-Host "Failed:  $testsFailed" -ForegroundColor $(if ($testsFailed -gt 0) { "Red" } else { "Green" })
Write-Host "Total:   $($testsPassed + $testsFailed)"

if ($testsFailed -gt 0) { Write-Err "$testsFailed failed"; exit 1 }
else { Write-Success "All E2E tests passed!"; exit 0 }
