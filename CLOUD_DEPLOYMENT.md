# Cloud Deployment Guide

## Azure Data Lake Deployment

### Prerequisites

- Azure subscription
- Azure Storage Account
- Azure Data Factory or Databricks workspace

### Configuration

1. **Set up Azure Storage Account**

```bash
az storage account create \
  --name myfeaturestore \
  --resource-group myresourcegroup \
  --location eastus
```

2. **Update Spark configuration for Azure**

```python
# In config/config.yaml
spark:
  configs:
    fs.azure.account.auth.type: "OAuth"
    fs.azure.account.oauth.provider.type: "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
    fs.azure.account.oauth2.client.id: "${AZURE_CLIENT_ID}"
    fs.azure.account.oauth2.client.secret: "${AZURE_CLIENT_SECRET}"
    fs.azure.account.oauth2.client.endpoint: "https://login.microsoftonline.com/${AZURE_TENANT_ID}/oauth2/v2.0/token"
```

3. **Update data paths for Azure**

```python
# Use Azure Data Lake paths
bronze_path = "abfss://data@myfeaturestore.dfs.core.windows.net/bronze"
silver_path = "abfss://data@myfeaturestore.dfs.core.windows.net/silver"
gold_path = "abfss://data@myfeaturestore.dfs.core.windows.net/gold"
```

4. **Deploy using Azure Data Factory**

```json
{
  "name": "FeatureStorePipeline",
  "properties": {
    "activities": [
      {
        "name": "BronzeLayer",
        "type": "Spark",
        "properties": {
          "script": "src/pipelines/bronze_ingest.py"
        }
      }
    ]
  }
}
```

## AWS S3 Deployment

### Prerequisites

- AWS account
- S3 bucket created
- IAM role with S3 access

### Configuration

1. **Create S3 buckets**

```bash
aws s3 mb s3://my-feature-store-bronze
aws s3 mb s3://my-feature-store-silver
aws s3 mb s3://my-feature-store-gold
```

2. **Update Spark configuration for AWS**

```python
# In Python code
spark._jsc.hadoopConfiguration().set("fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY"))
spark._jsc.hadoopConfiguration().set("fs.s3a.secret.key", os.getenv("AWS_SECRET_KEY"))
spark._jsc.hadoopConfiguration().set("fs.s3a.endpoint", "s3.amazonaws.com")
```

3. **Update data paths for S3**

```python
bronze_path = "s3a://my-feature-store-bronze/transactions"
silver_path = "s3a://my-feature-store-silver/features"
gold_path = "s3a://my-feature-store-gold/analytics"
```

4. **Deploy using AWS Glue**

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions

# Configure Spark for Glue
from src.pipelines import bronze_ingest

# Run pipeline
bronze_ingest.ingest_bronze_layer(config)
```

## Google Cloud Platform (GCP) Deployment

### Prerequisites

- GCP project
- GCS bucket created
- Service account with GCS access

### Configuration

1. **Create GCS buckets**

```bash
gsutil mb gs://my-feature-store-bronze
gsutil mb gs://my-feature-store-silver
gsutil mb gs://my-feature-store-gold
```

2. **Update Spark configuration for GCP**

```python
spark._jsc.hadoopConfiguration().set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
spark._jsc.hadoopConfiguration().set("fs.gs.auth.service.account.key.file", os.getenv("GOOGLE_APPLICATION_CREDENTIALS"))
```

3. **Update data paths for GCS**

```python
bronze_path = "gs://my-feature-store-bronze/transactions"
silver_path = "gs://my-feature-store-silver/features"
gold_path = "gs://my-feature-store-gold/analytics"
```

4. **Deploy using Google Dataproc**

```bash
gcloud dataproc jobs submit pyspark \
  gs://my-feature-store/src/orchestrator.py \
  --cluster=feature-store-cluster
```

## Kubernetes Deployment

### Create Docker image

```bash
docker build -t myregistry/feature-store:1.0 .
docker push myregistry/feature-store:1.0
```

### Create Kubernetes manifests

**deployment.yaml**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: feature-store
spec:
  replicas: 3
  selector:
    matchLabels:
      app: feature-store
  template:
    metadata:
      labels:
        app: feature-store
    spec:
      containers:
      - name: feature-store
        image: myregistry/feature-store:1.0
        env:
        - name: SPARK_MASTER
          value: "spark://spark-master:7077"
        volumeMounts:
        - name: data
          mountPath: /opt/feature_store/data
      volumes:
      - name: data
        persistentVolumeClaim:
          claimName: feature-store-pvc
```

**service.yaml**
```yaml
apiVersion: v1
kind: Service
metadata:
  name: feature-store
spec:
  selector:
    app: feature-store
  ports:
  - port: 8080
    targetPort: 8080
  type: LoadBalancer
```

### Deploy to Kubernetes

```bash
kubectl create namespace feature-store
kubectl apply -f deployment.yaml -n feature-store
kubectl apply -f service.yaml -n feature-store
```

## CI/CD Integration

### GitHub Actions to Cloud

```yaml
name: Deploy to Cloud

on:
  push:
    branches: [ main ]

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v3
    
    - name: Build image
      run: docker build -t myregistry/feature-store:${{ github.sha }} .
    
    - name: Push to registry
      run: |
        docker login -u ${{ secrets.DOCKER_USERNAME }} -p ${{ secrets.DOCKER_PASSWORD }}
        docker push myregistry/feature-store:${{ github.sha }}
    
    - name: Deploy to Kubernetes
      run: |
        kubectl set image deployment/feature-store \
          feature-store=myregistry/feature-store:${{ github.sha }}
```

## Environment Variables

### Azure

```bash
export AZURE_CLIENT_ID="your-client-id"
export AZURE_CLIENT_SECRET="your-client-secret"
export AZURE_TENANT_ID="your-tenant-id"
export AZURE_STORAGE_ACCOUNT="myfeaturestore"
```

### AWS

```bash
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
export AWS_DEFAULT_REGION="us-east-1"
```

### GCP

```bash
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/service-account-key.json"
export GCP_PROJECT_ID="your-project-id"
```

## Monitoring & Logging

### Azure Application Insights

```python
from applicationinsights import TelemetryClient

tc = TelemetryClient(os.getenv("INSTRUMENTATION_KEY"))
tc.track_event("PipelineStarted", {"operation": "bronze_ingest"})
```

### AWS CloudWatch

```python
import boto3

cloudwatch = boto3.client('cloudwatch')
cloudwatch.put_metric_data(
    Namespace='FeatureStore',
    MetricData=[
        {
            'MetricName': 'RowsProcessed',
            'Value': 5000
        }
    ]
)
```

### GCP Cloud Logging

```python
from google.cloud import logging

logging_client = logging.Client()
logger = logging_client.logger('feature-store')
logger.log_struct({"operation": "ingest", "rows": 5000})
```

## Cost Optimization

### 1. Storage Tiering

- Use cold storage for historical data
- Archive infrequently accessed data
- Implement lifecycle policies

### 2. Compute Optimization

- Use spot instances for non-critical workloads
- Scale down during off-peak hours
- Use managed services (Databricks, Glue) for auto-scaling

### 3. Network Optimization

- Use private endpoints to avoid egress charges
- Compress data in transit
- Batch API calls

## Best Practices

1. **Security**
   - Use managed identities, not keys
   - Encrypt data in transit and at rest
   - Implement VPC and firewall rules

2. **Reliability**
   - Implement retry logic
   - Use dead letter queues for failed messages
   - Set up alerting and monitoring

3. **Performance**
   - Partition data appropriately
   - Use compression (Parquet, ORC)
   - Optimize Spark configurations

4. **Cost**
   - Monitor and budget usage
   - Use reserved instances
   - Archive old data

## Troubleshooting

### Common Issues

**Issue**: "Access denied" when writing to cloud storage

**Solution**: Verify credentials and permissions
```bash
# Azure
az ad sp show --id $AZURE_CLIENT_ID

# AWS
aws iam get-user

# GCP
gcloud auth list
```

**Issue**: High latency when accessing cloud storage

**Solution**: Use VPC endpoints and optimize partitioning
```python
# Enable partition pruning
spark.sql("SET spark.sql.parquet.filterPushdown = true")
```

---

Choose the cloud provider that best fits your organization's infrastructure and requirements. Each platform offers excellent support for Spark and Delta Lake.
