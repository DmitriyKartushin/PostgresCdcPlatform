# Manual data script for Prime domain (PostgreSQL).
# Inserts/updates/deletes data in prime_db through psql in the running prime-db container.
# All changes go through CDC like any other change, so they can be observed in Kafka / IntegrationDB.
#
# Examples:
#   .\scripts\add-prime-data.ps1
#   .\scripts\add-prime-data.ps1 -ProductCode Prime.Family -ParticipantId 2001 -Amount 750.00
#   .\scripts\add-prime-data.ps1 -Action Contract -ProductCode Prime.Partners -ParticipantId 2002
#   .\scripts\add-prime-data.ps1 -Action Account -ContractId 3 -AccountType settlement
#   .\scripts\add-prime-data.ps1 -Action Payment -AccountId 3 -Amount 100.00 -ExternalRef MANUAL-001
#   .\scripts\add-prime-data.ps1 -Action SetStatus -ContractId 3 -Status active
#   .\scripts\add-prime-data.ps1 -Action Delete -ContractId 3
#   .\scripts\add-prime-data.ps1 -Action List

param(
    [ValidateSet("Scenario", "Contract", "Account", "Payment", "SetStatus", "Delete", "List")]
    [string]$Action = "Scenario",
    [string]$ProductCode = "Prime.Family",
    [long]$ParticipantId = 2001,
    [ValidateSet("active", "pending", "closed")]
    [string]$Status = "active",
    [long]$ContractId = 0,
    [ValidateSet("settlement", "reserve", "deposit")]
    [string]$AccountType = "settlement",
    [long]$AccountId = 0,
    [decimal]$Amount = 1000.00,
    [string]$ExternalRef = ""
)

$ErrorActionPreference = "Stop"
$DbContainer = "prime-db"
$DbUser = "prime_user"
$DbName = "prime_db"

function Write-Success { param([string]$msg) Write-Host "SUCCESS: $msg" -ForegroundColor Green }
function Write-Err { param([string]$msg) Write-Host "ERROR: $msg" -ForegroundColor Red }

function Invoke-PrimeSql {
    param(
        [string]$sql,
        [hashtable]$variables = @{}
    )

    $arguments = @(
        "exec", "-i", $DbContainer, "psql",
        "-U", $DbUser, "-d", $DbName,
        "-q", "-t", "-A",
        "-v", "ON_ERROR_STOP=1"
    )

    foreach ($key in $variables.Keys) {
        $arguments += @("-v", "${key}=$($variables[$key])")
    }

    # psql substitutes :'var' / :var only when reading a script, not with -c.
    $arguments += @("-f", "-")

    $output = $sql | & docker @arguments 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw "psql failed (exit code $LASTEXITCODE): $($output -join "`n")"
    }

    return $output
}

function Invoke-PrimeSqlValue {
    param(
        [string]$sql,
        [hashtable]$variables = @{}
    )

    $values = @(Invoke-PrimeSql -sql $sql -variables $variables | Where-Object { $_ -match '^\d+$' })
    if ($values.Count -eq 0) {
        throw "Query returned no id: $sql"
    }

    return [long]$values[0]
}

# Check Docker and prime-db availability
try {
    docker --version | Out-Null
} catch {
    Write-Err "Docker not available"
    exit 1
}

if ((docker inspect --format="{{.State.Status}}" $DbContainer 2>$null) -ne "running") {
    Write-Err "$DbContainer is not running. Start it with: docker compose up -d"
    exit 1
}

try {
    switch ($Action) {
        "Scenario" {
            $contractId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.contracts (product_code, participant_id, status)
VALUES (:'product_code', :participant_id, :'status')
RETURNING contract_id;
"@ -variables @{
                product_code   = $ProductCode
                participant_id = $ParticipantId
                status         = $Status
            }
            Write-Success "Contract created: contract_id=$contractId (product_code=$ProductCode, participant_id=$ParticipantId, status=$Status)"

            $accountId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.accounts (contract_id, account_type, status)
VALUES (:contract_id, :'account_type', 'active')
RETURNING account_id;
"@ -variables @{
                contract_id  = $contractId
                account_type = $AccountType
            }
            Write-Success "Account created: account_id=$accountId (contract_id=$contractId, account_type=$AccountType)"

            $ref = if ([string]::IsNullOrWhiteSpace($ExternalRef)) { "MANUAL-$contractId" } else { $ExternalRef }
            $paymentId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.payments (account_id, external_ref, amount)
VALUES (:account_id, :'external_ref', :amount)
RETURNING payment_id;
"@ -variables @{
                account_id   = $accountId
                external_ref = $ref
                amount       = $Amount.ToString([System.Globalization.CultureInfo]::InvariantCulture)
            }
            Write-Success "Payment created: payment_id=$paymentId (account_id=$accountId, external_ref=$ref, amount=$Amount)"
        }

        "Contract" {
            $contractId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.contracts (product_code, participant_id, status)
VALUES (:'product_code', :participant_id, :'status')
RETURNING contract_id;
"@ -variables @{
                product_code   = $ProductCode
                participant_id = $ParticipantId
                status         = $Status
            }
            Write-Success "Contract created: contract_id=$contractId (product_code=$ProductCode, participant_id=$ParticipantId, status=$Status)"
        }

        "Account" {
            if ($ContractId -le 0) { throw "ContractId is required for Action=Account" }
            $accountId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.accounts (contract_id, account_type, status)
VALUES (:contract_id, :'account_type', 'active')
RETURNING account_id;
"@ -variables @{
                contract_id  = $ContractId
                account_type = $AccountType
            }
            Write-Success "Account created: account_id=$accountId (contract_id=$ContractId, account_type=$AccountType)"
        }

        "Payment" {
            if ($AccountId -le 0) { throw "AccountId is required for Action=Payment" }
            $ref = if ([string]::IsNullOrWhiteSpace($ExternalRef)) { "MANUAL-$(Get-Date -Format 'yyyyMMddHHmmss')" } else { $ExternalRef }
            $paymentId = Invoke-PrimeSqlValue -sql @"
INSERT INTO prime.payments (account_id, external_ref, amount)
VALUES (:account_id, :'external_ref', :amount)
RETURNING payment_id;
"@ -variables @{
                account_id   = $AccountId
                external_ref = $ref
                amount       = $Amount.ToString([System.Globalization.CultureInfo]::InvariantCulture)
            }
            Write-Success "Payment created: payment_id=$paymentId (account_id=$AccountId, external_ref=$ref, amount=$Amount)"
        }

        "SetStatus" {
            if ($ContractId -le 0) { throw "ContractId is required for Action=SetStatus" }
            $updated = Invoke-PrimeSql -sql @"
UPDATE prime.contracts
SET status = :'status', updated_at = NOW()
WHERE contract_id = :contract_id
RETURNING contract_id;
"@ -variables @{
                contract_id = $ContractId
                status      = $Status
            }
            if (@($updated | Where-Object { $_ -match '^\d+$' }).Count -eq 0) {
                Write-Err "Contract with contract_id=$ContractId not found"
                exit 1
            }
            Write-Success "Contract updated: contract_id=$ContractId status=$Status"
        }

        "Delete" {
            if ($ContractId -le 0) { throw "ContractId is required for Action=Delete" }
            $deleted = Invoke-PrimeSql -sql @"
DELETE FROM prime.payments
WHERE account_id IN (SELECT account_id FROM prime.accounts WHERE contract_id = :contract_id);
DELETE FROM prime.accounts WHERE contract_id = :contract_id;
DELETE FROM prime.contracts WHERE contract_id = :contract_id
RETURNING contract_id;
"@ -variables @{ contract_id = $ContractId }
            if (@($deleted | Where-Object { $_ -match '^\d+$' }).Count -eq 0) {
                Write-Err "Contract with contract_id=$ContractId not found"
                exit 1
            }
            Write-Success "Contract deleted: contract_id=$ContractId (with accounts and payments)"
        }

        "List" {
            Write-Host ""
            Write-Host "=== prime.contracts ===" -ForegroundColor Yellow
            Invoke-PrimeSql -sql "SELECT contract_id, product_code, participant_id, status FROM prime.contracts ORDER BY contract_id;" | Out-Host
            Write-Host ""
            Write-Host "=== prime.accounts ===" -ForegroundColor Yellow
            Invoke-PrimeSql -sql "SELECT account_id, contract_id, account_type, status FROM prime.accounts ORDER BY account_id;" | Out-Host
            Write-Host ""
            Write-Host "=== prime.payments ===" -ForegroundColor Yellow
            Invoke-PrimeSql -sql "SELECT payment_id, account_id, COALESCE(external_ref, '') AS external_ref, amount FROM prime.payments ORDER BY payment_id;" | Out-Host
        }
    }
} catch {
    Write-Err $_.Exception.Message
    exit 1
}
