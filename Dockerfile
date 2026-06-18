# Feature Store - Dockerfile
# Production-ready PySpark + Delta Lake environment

FROM python:3.10-slim

# Set working directory
WORKDIR /opt/feature_store

# Install system dependencies
RUN apt-get update && apt-get install -y \
    openjdk-11-jdk-headless \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Set Java home
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

# Copy requirements
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy project code
COPY . .

# Create necessary directories
RUN mkdir -p logs data/raw data/delta_store data/metadata

# Set environment variables
ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=/usr/local/bin/python
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python

# Expose port for Spark UI (optional)
EXPOSE 4040

# Default command
CMD ["python", "src/orchestrator.py"]
