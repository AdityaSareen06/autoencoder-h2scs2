@echo off
echo Starting Live Anomaly Detection Dashboard PoC...

echo Make sure you have already started RabbitMQ using run_rabbitmq.bat!
echo.
pause

echo Starting Synthetic Data Generator...
start "Data Generator" cmd /k "python generator.py"

timeout /t 2 /nobreak >nul

echo Starting Inference Engine...
start "Inference Engine" cmd /k "python inference.py"

timeout /t 3 /nobreak >nul

echo Starting Live Dashboard...
start "Live Dashboard" cmd /k "streamlit run app.py"

echo.
echo All services launched! You can close this window.
