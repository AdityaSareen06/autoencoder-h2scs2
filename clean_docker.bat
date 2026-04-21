@echo off
echo [CLEANUP] Stopping and removing all PoC Docker resources...

:: Stop manual container if it exists
docker stop poc-rabbitmq >nul 2>&1
docker rm poc-rabbitmq >nul 2>&1

:: Stop docker-compose services
docker compose down --remove-orphans

echo [SUCCESS] Docker environment cleaned!
pause
