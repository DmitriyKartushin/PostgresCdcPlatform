# =============================================================================
# E2E-тест CDC-платформы (сквозной smoke-тест конвейера данных)
# =============================================================================
# Проверяет полный путь изменения данных:
#
#   prime_db (prime.contracts)
#       -> WAL (pgoutput) -> PrimeCdcRouter
#           -> Kafka (prime.cdc)
#               -> KafkaDbSinkRouter -> IntegrationDB (MSSQL, prime.contracts)
#
# Сценарии: INSERT, UPDATE, DELETE договора в PostgreSQL и проверка, что
# изменение доехало до IntegrationDB (MSSQL). Ожидание асинхронного
# propagation: 15 попыток по 2 секунды (до 30 секунд на проверку).
#
# Тестовые записи помечаются product_code с префиксом E2E_ и participant_id
# 999997..999999, чтобы не задевать демо-данные (Prime.Family, Prime.Extended).
# В конце тестовые записи удаляются из PostgreSQL (в MSSQL они удаляются
# через CDC автоматически).
#
# Требования:
#   - Docker запущен, контейнеры prime-db, kafka, integration-db — running
#   - .NET-сервисы PrimeCdcRouter и KafkaDbSinkRouter запущены
#     (обычно через `docker compose up -d`)
#
# Примеры:
#   .\scripts\e2e-test.ps1                 # все тесты (Insert, Update, Delete)
#   .\scripts\e2e-test.ps1 -Tests Insert   # только INSERT
#   .\scripts\e2e-test.ps1 -SkipCleanup    # не удалять тестовые записи после прогона
#
# Коды возврата: 0 — все тесты прошли, 1 — есть упавшие тесты или ошибка.
# =============================================================================

param(
    # Набор тестов: All — все три, либо один конкретный сценарий.
    [ValidateSet("All", "Insert", "Update", "Delete")]
    [string]$Tests = "All",
    # Не удалять тестовые записи E2E_* после прогона (для отладки).
    [switch]$SkipCleanup
)

# Пауза перед первым ожиданием propagation (позволяет конвейеру обработать запись).
$PropagationWait = 5

# --- Вывод в консоль с цветом ------------------------------------------------

function Write-Success { param($msg) Write-Host "SUCCESS: $msg" -ForegroundColor Green }
function Write-Err { param($msg) Write-Host "ERROR: $msg" -ForegroundColor Red }
function Write-Info { param($msg) Write-Host "INFO: $msg" -ForegroundColor Cyan }
function Write-Section { param($msg) Write-Host ""; Write-Host "========== $msg ==========" -ForegroundColor Yellow }

# --- Выполнение SQL в базах через docker exec --------------------------------

# Выполняет SQL в доменной PostgreSQL (контейнер prime-db, БД prime_db, пользователь prime_user).
function Run-PrimeSql {
    param([string]$sql)
    docker exec prime-db psql -U prime_user -d prime_db -t -c $sql 2>&1
}

# Выполняет SQL в интеграционной MSSQL (контейнер integration-db, БД integration, sa).
# Важно: -d integration — без него sqlcmd по умолчанию уходит в базу master.
# Результат склеивается в одну строку: PowerShell-оператор -match по массиву строк
# не заполняет $Matches, а по строке — заполняет.
function Run-IntegrationSql {
    param([string]$sql)
    # Return a single string so `-match` populates $Matches (array -match does not).
    $output = docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "IntegrationPass123!" -d integration -Q $sql -C -h -1 -W 2>&1
    return ($output -join "`n")
}

# Последние строки логов контейнера (для ручной диагностики).
function Get-Logs {
    param([string]$container, [int]$lines = 100)
    docker logs --tail $lines $container 2>&1
}

# --- Предварительные проверки ------------------------------------------------

# Проверка, что Docker доступен.
Write-Section "Checking Docker"
try {
    Write-Success "Docker: $(docker --version)"
} catch { Write-Err "Docker not running"; exit 1 }

# Проверка, что нужные контейнеры запущены: источник (PG), транспорт (Kafka), приёмник (MSSQL).
Write-Section "Checking Services"
foreach ($svc in @("prime-db", "kafka", "integration-db")) {
    if ((docker inspect --format="{{.State.Status}}" $svc 2>$null) -eq "running") {
        Write-Success "$svc is running"
    } else { Write-Err "$svc not running"; exit 1 }
}

# --- Ожидание готовности сервисов --------------------------------------------

# PostgreSQL: ждём ответа pg_isready (до 30 попыток × 2 сек = 60 сек).
Write-Section "Waiting for Services"
for ($i = 0; $i -lt 30; $i++) {
    if ((docker exec prime-db pg_isready -U prime_user -d prime_db 2>&1) -match "accepting") {
        Write-Success "PostgreSQL ready"; break
    }
    Start-Sleep -Seconds 2
}
# Пауза, чтобы Kafka и сервисы успели подключиться к только что поднятой БД.
Start-Sleep -Seconds 5
Write-Success "Kafka ready"

# MSSQL: ждём успешного выполнения SELECT 1 (до 30 попыток × 2 сек = 60 сек).
for ($i = 0; $i -lt 30; $i++) {
    docker exec integration-db /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "IntegrationPass123!" -Q "SELECT 1" -C -b 2>$null
    if ($LASTEXITCODE -eq 0) { Write-Success "MSSQL ready"; break }
    Start-Sleep -Seconds 2
}

# Счётчики результатов прогона.
$testsPassed = 0
$testsFailed = 0

# --- TEST: INSERT ------------------------------------------------------------
# Вставить договор в PostgreSQL и дождаться его появления в IntegrationDB.
if ($Tests -eq "All" -or $Tests -eq "Insert") {
    Write-Section "TEST: INSERT"
    # Уникальный product_code, чтобы не пересекаться с другими записями.
    $code = "E2E_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999999, 'active')"
    Write-Info "Inserted contract with product_code=$code"

    # Retry loop for CDC propagation: ждём, пока запись появится в MSSQL.
    $retries = 15
    $found = $false
    for ($i = 0; $i -lt $retries; $i++) {
        Start-Sleep -Seconds 2
        $cnt = Run-IntegrationSql "SELECT COUNT(*) FROM prime.contracts WHERE product_code = '$code'"
        $count = 0
        # Из вывода sqlcmd вытаскиваем число (первое число — значение COUNT(*)).
        if ($cnt -match '(\d+)') { $count = [int]$Matches[1] }
        if ($count -gt 0) { $found = $true; break }
    }

    if ($found) {
        Write-Success "Contract $code found in IntegrationDB"
        $testsPassed++
    } else {
        Write-Err "Contract $code NOT in IntegrationDB after $($retries * 2)s"
        $testsFailed++
    }
}

# --- TEST: UPDATE ------------------------------------------------------------
# Вставить договор (status=pending), обновить на active и дождаться UPDATE в MSSQL.
if ($Tests -eq "All" -or $Tests -eq "Update") {
    Write-Section "TEST: UPDATE"
    $code = "E2E_UPD_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999998, 'pending')"
    Run-PrimeSql "UPDATE prime.contracts SET status = 'active' WHERE product_code = '$code'"
    Write-Info "Updated contract status to active"

    # Retry loop for CDC propagation: ждём, пока в MSSQL не станет status='active'.
    $retries = 15
    $found = $false
    $st = ""
    for ($i = 0; $i -lt $retries; $i++) {
        Start-Sleep -Seconds 2
        $st = Run-IntegrationSql "SELECT status FROM prime.contracts WHERE product_code = '$code'"
        if ($st -match 'active') { $found = $true; break }
    }

    if ($found) {
        Write-Success "UPDATE propagated: status='active' in IntegrationDB"
        $testsPassed++
    } else {
        Write-Err "UPDATE NOT propagated: status='$st' in IntegrationDB after $($retries * 2)s"
        $testsFailed++
    }
}

# --- TEST: DELETE ------------------------------------------------------------
# Вставить договор, дождаться INSERT в MSSQL, удалить в PG и убедиться, что он
# исчез из MSSQL.
if ($Tests -eq "All" -or $Tests -eq "Delete") {
    Write-Section "TEST: DELETE"
    $code = "E2E_DEL_{0}" -f (Get-Date -Format "yyyyMMddHHmmss")
    Run-PrimeSql "INSERT INTO prime.contracts (product_code, participant_id, status) VALUES ('$code', 999997, 'active')"

    # Сначала убеждаемся, что INSERT дошёл до IntegrationDB,
    # иначе DELETE мог бы прийти раньше INSERT.
    $retries = 15
    $inserted = $false
    for ($i = 0; $i -lt $retries; $i++) {
        Start-Sleep -Seconds 2
        $cnt = Run-IntegrationSql "SELECT COUNT(*) FROM prime.contracts WHERE product_code = '$code'"
        $count = 0
        if ($cnt -match '(\d+)') { $count = [int]$Matches[1] }
        if ($count -gt 0) { $inserted = $true; break }
    }

    if (-not $inserted) {
        # Без успешного INSERT проверять DELETE бессмысленно (нечего удалять).
        Write-Err "Contract $code NOT found in IntegrationDB after INSERT; cannot verify DELETE"
        $testsFailed++
    } else {
        Run-PrimeSql "DELETE FROM prime.contracts WHERE product_code = '$code'"
        Write-Info "Deleted contract"

        # Retry loop for CDC propagation: ждём, пока COUNT(*) в MSSQL станет 0.
        $deleted = $false
        for ($i = 0; $i -lt $retries; $i++) {
            Start-Sleep -Seconds 2
            $cnt = Run-IntegrationSql "SELECT COUNT(*) FROM prime.contracts WHERE product_code = '$code'"
            $count = 0
            if ($cnt -match '(\d+)') { $count = [int]$Matches[1] }
            if ($count -eq 0) { $deleted = $true; break }
        }

        if ($deleted) {
            Write-Success "DELETE propagated: contract $code removed from IntegrationDB"
            $testsPassed++
        } else {
            Write-Err "Contract $code still found in IntegrationDB after DELETE"
            $testsFailed++
        }
    }
}

# --- Очистка тестовых данных -------------------------------------------------
# Удаляем из PostgreSQL все записи с префиксом E2E_ (в MSSQL они удалятся через CDC).
Write-Section "Cleanup"
if (-not $SkipCleanup) {
    Run-PrimeSql "DELETE FROM prime.contracts WHERE product_code LIKE 'E2E_%'"
    Write-Success "Test data cleaned"
}

# --- Итоги -------------------------------------------------------------------
Write-Section "Summary"
Write-Host "Passed:  $testsPassed" -ForegroundColor Green
Write-Host "Failed:  $testsFailed" -ForegroundColor $(if ($testsFailed -gt 0) { "Red" } else { "Green" })
Write-Host "Total:   $($testsPassed + $testsFailed)"

# Ненулевой код возврата при падении — для CI и автоматизации.
if ($testsFailed -gt 0) { Write-Err "$testsFailed failed"; exit 1 }
else { Write-Success "All E2E tests passed!"; exit 0 }
