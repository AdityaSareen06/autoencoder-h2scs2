@echo off
setlocal
echo ==========================================================
echo       PoC ALL-IN-ONE DOCKER STARTUP
echo ==========================================================
echo.

echo [1/3] Cleaning up any existing containers...
:: Stop manual container if it exists
docker stop poc-rabbitmq >nul 2>&1
docker rm poc-rabbitmq >nul 2>&1

:: Stop compose stack if it exists
docker compose down --remove-orphans >nul 2>&1

echo [2/3] Checking and Syncing Services (RabbitMQ, Generator, Inference, Dashboard)...
echo [NOTE] Docker will only install requirements if requirements.txt has changed.
echo [NOTE] The "Building" phase below is just a quick integrity check if already cached.
docker compose up --build -d

if %ERRORLEVEL% NEQ 0 (
    echo.
    echo [ERROR] Docker Compose failed to start. Please check the logs above.
    pause
    exit /b %ERRORLEVEL%
)

echo.
echo [3/3] Services are running in the background!
echo ==========================================================
echo [LINK] Dashboard: http://localhost:8501
echo [LINK] RabbitMQ : http://localhost:15672
echo ==========================================================
echo.
echo * This window will now wait...
echo * Press any key when you are finished to STOP ALL SERVICES.
echo.
pause

echo [STOP] Shutting down all services...
docker compose down
echo [DONE] Goodbye!
timeout /t 3 >nul
