@echo off
set "CONTAINER_NAME=poc-rabbitmq"

echo [CLEANUP] Ensuring no conflicting container exists...
docker stop %CONTAINER_NAME% >nul 2>&1
docker rm %CONTAINER_NAME% >nul 2>&1

echo [START] Starting RabbitMQ (3-management) on ports 5672 and 15672...
docker run -d --hostname my-rabbit --name %CONTAINER_NAME% -p 5672:5672 -p 15672:15672 rabbitmq:3-management

echo [INFO] RabbitMQ is starting...
echo [LINK] Management UI: http://localhost:15672 (guest/guest)
pause
