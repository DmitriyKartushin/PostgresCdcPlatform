# Универсальный runtime-образ для .NET-сервисов платформы.
# Проект передаётся build-аргументом PROJECT (например, PrimeCdcRouter).
#
# Сборка двухшаговая (см. scripts/build-services.ps1):
#   1. На хосте: dotnet publish src/<Project>/<Project>.csproj -c Release -o artifacts/publish/<Project>
#   2. В Docker: docker compose build <service>  (копирует уже собранный artifacts/publish/<Project>)
#
# Restore внутри Docker не выполняется: в изолированных сетях контейнеры могут не иметь
# доступа к nuget.org, а на хосте пакеты уже есть в NuGet-кэше.

ARG PROJECT
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
ARG PROJECT
ENV SERVICE_DLL=${PROJECT}.dll
WORKDIR /app

COPY artifacts/publish/${PROJECT}/ ./

# exec позволяет dotnet получать SIGTERM и корректно завершаться (graceful shutdown).
ENTRYPOINT ["sh", "-c", "exec dotnet \"$SERVICE_DLL\""]
