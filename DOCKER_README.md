
# Feature Store Docker Build Instructions

## Prerequisites

- Docker Engine 20.10+
- Docker Compose 1.29+
- 4GB RAM minimum (8GB recommended)

## Build and Run

### Option 1: Using Docker Compose (Recommended)

```bash
# Build image
docker-compose build

# Run pipeline
docker-compose up

# Run in background
docker-compose up -d

# View logs
docker-compose logs -f feature-store

# Stop services
docker-compose down
```

### Option 2: Using Docker Directly

```bash
# Build image
docker build -t feature-store:1.0 .

# Run container
docker run -it \
  -v $(pwd)/data:/opt/feature_store/data \
  -v $(pwd)/logs:/opt/feature_store/logs \
  -v $(pwd)/config:/opt/feature_store/config \
  -p 4040:4040 \
  feature-store:1.0

# Run with custom command
docker run -it \
  -v $(pwd)/data:/opt/feature_store/data \
  feature-store:1.0 \
  python src/pipelines/bronze_ingest.py
```

## Environment Variables

- `PYSPARK_PYTHON`: Python executable path (default: /usr/local/bin/python)
- `LOG_LEVEL`: Logging level (default: INFO)
- `SPARK_MASTER_URL`: Spark master URL (optional, for distributed mode)

## Accessing Spark UI

After running the container, access Spark UI at:
```
http://localhost:4040
```

## Docker Troubleshooting

### Issue: Out of Memory

Increase Docker desktop memory allocation:
1. Open Docker Desktop settings
2. Go to Resources
3. Increase Memory to at least 8GB

### Issue: Java not found

Ensure the image builds correctly:
```bash
docker build --no-cache -t feature-store:1.0 .
```

### Issue: Permission denied for data directory

Fix volume permissions:
```bash
chmod -R 777 ./data ./logs
```

## Production Deployment

For Kubernetes deployment, use:
```bash
docker build -t your-registry/feature-store:1.0 .
docker push your-registry/feature-store:1.0
```

Then deploy using Kubernetes manifests in `k8s/` directory.
