# Use a lightweight python image
FROM python:3.10-slim

# Set working directory
WORKDIR /app

# Copy requirements and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the poc scripts
COPY . .

# Environment variables
ENV PYTHONUNBUFFERED=1
