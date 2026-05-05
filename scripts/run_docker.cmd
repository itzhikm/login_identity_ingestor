@echo off
setlocal

REM Build the ingestor image and run it as a named, detached container.
REM Re-running this script rebuilds the image and replaces the container.
REM
REM Inside the container, "localhost" is the container itself. If your .env
REM points Kafka/Postgres at localhost, change those entries to
REM host.docker.internal (already wired below via --add-host).

set "SCRIPT_DIR=%~dp0"
set "REPO_ROOT=%SCRIPT_DIR%.."

set "IMAGE=login-identity-ingestor:latest"
set "CONTAINER=login-identity-ingestor"

pushd "%REPO_ROOT%" || exit /b 1

if not exist "Dockerfile" (
    echo [run_docker] Dockerfile not found in %CD%
    popd
    exit /b 1
)
if not exist ".env" (
    echo [run_docker] .env not found in %CD%
    popd
    exit /b 1
)

echo [run_docker] removing existing container "%CONTAINER%" if any
docker rm -f "%CONTAINER%" >nul 2>&1

echo [run_docker] building image "%IMAGE%"
docker build -t "%IMAGE%" .
if errorlevel 1 (
    echo [run_docker] build failed
    popd
    exit /b 1
)

echo [run_docker] starting container "%CONTAINER%"
docker run ^
    --detach ^
    --name "%CONTAINER%" ^
    --env-file .env ^
    --add-host=host.docker.internal:host-gateway ^
    --restart unless-stopped ^
    "%IMAGE%"
if errorlevel 1 (
    echo [run_docker] run failed
    popd
    exit /b 1
)

echo.
echo [run_docker] container "%CONTAINER%" started
echo follow logs:  docker logs -f %CONTAINER%
echo stop:         docker stop %CONTAINER%

popd
endlocal
