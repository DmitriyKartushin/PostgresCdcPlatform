# Publishes .NET services on the host and builds their Docker images for docker-compose.
# Usage:
#   .\scripts\build-services.ps1
#   .\scripts\build-services.ps1 -Service PrimeCdcRouter
# Then:
#   docker compose up -d
#   docker compose logs -f prime-cdc-router kafka-db-sink-router aggregate-event-publisher load-generator

param(
    [ValidateSet("All", "PrimeCdcRouter", "KafkaDbSinkRouter", "AggregateEventPublisher", "LoadGenerator")]
    [string]$Service = "All"
)

$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent $PSScriptRoot
$PublishRoot = Join-Path $Root "artifacts\publish"

$serviceMap = [ordered]@{
    "PrimeCdcRouter"          = "prime-cdc-router"
    "KafkaDbSinkRouter"       = "kafka-db-sink-router"
    "AggregateEventPublisher" = "aggregate-event-publisher"
    "LoadGenerator"           = "load-generator"
}

if ($Service -eq "All") {
    $selected = @($serviceMap.Keys)
} else {
    $selected = @($Service)
}

Push-Location $Root
try {
    foreach ($project in $selected) {
        $composeService = $serviceMap[$project]
        $projectPath = Join-Path $Root "src\$project\$project.csproj"
        $publishDir = Join-Path $PublishRoot $project

        Write-Host "Publishing $project -> artifacts/publish/$project ..." -ForegroundColor Cyan
        if (Test-Path $publishDir) {
            Remove-Item $publishDir -Recurse -Force
        }

        & dotnet publish $projectPath -c Release -o $publishDir --nologo
        if ($LASTEXITCODE -ne 0) {
            throw "dotnet publish failed for $project (exit code $LASTEXITCODE)"
        }

        Write-Host "Building Docker image for $composeService ..." -ForegroundColor Cyan
        & docker compose build $composeService
        if ($LASTEXITCODE -ne 0) {
            throw "docker compose build failed for $composeService (exit code $LASTEXITCODE)"
        }
    }

    Write-Host "SUCCESS: service images are up to date." -ForegroundColor Green
} finally {
    Pop-Location
}
