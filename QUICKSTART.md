# Quick Reference Guide

## 🚀 Quick Start Commands

```bash
# Install dependencies
pip install -r requirements.txt

# Run full pipeline
python src/orchestrator.py

# Run tests
pytest tests/ -v --cov=src

# Run specific pipeline
python src/pipelines/bronze_ingest.py

# Format code
black src/ tests/

# Lint code
flake8 src/ tests/

# Type check
mypy src/ --ignore-missing-imports
```

## 🐳 Docker Commands

```bash
# Build image
docker build -t feature-store:1.0 .

# Run with Docker Compose
docker-compose up

# Run in background
docker-compose up -d

# View logs
docker-compose logs -f feature-store

# Stop services
docker-compose down

# Run specific container
docker-compose run feature-store python src/pipelines/bronze_ingest.py
```

## 📂 Key Files to Edit

### Configuration
- `config/config.yaml` - Pipeline settings and paths

### Source Code
- `src/orchestrator.py` - Main entry point
- `src/pipelines/bronze_ingest.py` - Raw data ingestion
- `src/pipelines/silver_features.py` - Feature engineering
- `src/pipelines/gold_analytics.py` - Analytics layer
- `src/utils/*.py` - Utility modules

### Tests
- `tests/test_utils.py` - Unit tests
- `tests/test_integration.py` - Integration tests

### Documentation
- `README.md` - Project overview
- `ARCHITECTURE.md` - Technical architecture
- `CLOUD_DEPLOYMENT.md` - Cloud setup
- `CONTRIBUTING.md` - Development guide

## 🔑 Key Classes & Functions

### Logger
```python
from src.utils import setup_logger, PipelineLogger

logger = setup_logger(__name__, log_level="INFO", log_file="logs/app.log")

with PipelineLogger(logger, "Operation Name") as pipeline:
    # Your code here
    pass
```

### Configuration
```python
from src.utils import ConfigLoader

config = ConfigLoader("config/config.yaml")
paths = config.get_data_paths()
spark_configs = config.get_spark_configs()
```

### Spark Session
```python
from src.utils import SparkSessionManager

spark = SparkSessionManager.create_session(
    app_name="MyApp",
    spark_configs={},
    log_level="ERROR"
)
```

### Data Validation
```python
from src.utils import DataValidator

validator = DataValidator()
validator.validate_schema(df, ["col1", "col2"])
validator.check_null_values(df, "col1")
profile = validator.get_data_profile(df)
```

### Data Loading
```python
from src.utils import DataLoader, DataWriter

loader = DataLoader(spark)
df = loader.load_csv("data/file.csv")
df = loader.load_delta("data/delta_table")

writer = DataWriter(spark)
writer.write_delta(df, "data/output", mode="overwrite")
```

### Monitoring
```python
from src.utils import PipelineMetrics, DataQualityMetrics

metrics = PipelineMetrics("data/metadata")
metrics.record_operation("ingest", "raw", "bronze", 1000, 5.2)
metrics.save_metrics()

quality = DataQualityMetrics("data/metadata")
quality.record_quality_check("nulls_check", "table", 1000, 0)
quality.save_quality_report()
```

### SCD Type 2
```python
from src.utils import SCDType2Handler

handler = SCDType2Handler(spark)
result = handler.apply_scd_type2(
    existing_df=old_data,
    new_data_df=new_data,
    key_columns=["id"],
    change_columns=["name", "email"]
)
```

## 📊 Project Hierarchy

```
Tier 3 (Most Advanced)
├─ Docker & CI/CD
├─ Cloud Deployment
└─ Real Datasets

Tier 2 (Enterprise)
├─ Testing (90%+ coverage)
├─ SCD Type 2
├─ Monitoring
└─ Orchestrator

Tier 1 (Foundation)
├─ Structure
├─ Utilities
├─ Error Handling
└─ Configuration
```

## 🧪 Test Commands

```bash
# All tests
pytest tests/ -v

# Specific test file
pytest tests/test_utils.py -v

# Specific test class
pytest tests/test_utils.py::TestConfigLoader -v

# Specific test
pytest tests/test_utils.py::TestConfigLoader::test_get_project_name -v

# With coverage
pytest tests/ -v --cov=src --cov-report=html

# Run without slow tests
pytest tests/ -v -m "not slow"

# Run with print statements
pytest tests/ -v -s
```

## 📈 Performance Tuning

```yaml
# In config/config.yaml
spark:
  configs:
    spark.sql.shuffle.partitions: "4"  # Increase for large data
    spark.driver.memory: "2g"
    spark.executor.memory: "2g"
    spark.default.parallelism: "4"
```

## 🔍 Debugging

```python
# Show DataFrame content
df.show()
df.show(20, truncate=False)

# Print schema
df.printSchema()

# Get statistics
df.describe().show()

# Count rows
print(f"Total rows: {df.count()}")

# Check columns
print(f"Columns: {df.columns}")

# Debug logging
logger.debug(f"Variable value: {value}")
```

## 📝 Logging Levels

```python
logger.debug("Detailed information for debugging")
logger.info("General information")
logger.warning("Warning message")
logger.error("Error message")
logger.critical("Critical error")
```

## 🔐 Environment Variables

```bash
# For cloud deployment
export AZURE_CLIENT_ID="value"
export AWS_ACCESS_KEY_ID="value"
export GOOGLE_APPLICATION_CREDENTIALS="path"

# For local development
export FEATURE_STORE_ENV="development"
export LOG_LEVEL="DEBUG"
```

## 📋 File Locations

```
data/
├── raw/                      # Input data
├── delta_store/
│   ├── bronze/              # Raw data tables
│   ├── silver/              # Processed features
│   └── gold/                # Analytics tables
└── metadata/                # Metrics & logs

logs/
├── orchestrator.log         # Main logs
├── bronze_ingest.log
├── silver_transform.log
└── gold_analytics.log

.github/workflows/
├── ci-cd.yaml              # Quality & tests
└── integration-tests.yaml  # Integration tests
```

## 🎯 Common Tasks

### Add a new utility module
1. Create file in `src/utils/`
2. Add class/function with docstrings
3. Add to `src/utils/__init__.py`
4. Add tests in `tests/test_utils.py`
5. Document in `ARCHITECTURE.md`

### Add a new pipeline
1. Create file in `src/pipelines/`
2. Import utilities from `src.utils`
3. Implement with error handling
4. Add tests in `tests/test_integration.py`
5. Update `src/orchestrator.py`

### Deploy to cloud
1. Follow `CLOUD_DEPLOYMENT.md`
2. Update paths for cloud storage
3. Set environment variables
4. Test locally with Docker first
5. Push to cloud

### Update documentation
1. Edit markdown files
2. Run spell check
3. Verify code examples work
4. Update Table of Contents if needed
5. Commit with `docs:` prefix

## ⚡ Pro Tips

- Use `docker-compose up` for reproducible environments
- Run tests before committing: `pytest tests/ -v --cov=src`
- Check code quality: `black src/ && flake8 src/`
- View Spark UI at `http://localhost:4040` during execution
- Enable debug logging for troubleshooting
- Check `data/metadata/*.json` for execution metrics
- Use `git status` to see what changed

## 🆘 Troubleshooting

| Issue | Solution |
|-------|----------|
| "Spark session not found" | Call `SparkSessionManager.create_session()` first |
| "Column not found" | Check DataFrame schema with `df.printSchema()` |
| "Out of memory" | Increase Spark memory in config or Docker settings |
| "Permission denied" | Check file permissions and environment variables |
| "Import error" | Install dependencies: `pip install -r requirements.txt` |
| "Test failures" | Run with `-v -s` for detailed output |
| "Docker build fails" | Clear cache: `docker builder prune` |

---

**Quick Links**
- 📖 [README.md](README.md) - Overview
- 🏗️ [ARCHITECTURE.md](ARCHITECTURE.md) - Technical details  
- ☁️ [CLOUD_DEPLOYMENT.md](CLOUD_DEPLOYMENT.md) - Cloud setup
- 🐳 [DOCKER_README.md](DOCKER_README.md) - Docker guide
- 📝 [CONTRIBUTING.md](CONTRIBUTING.md) - Development
- ✅ [TIER3_IMPLEMENTATION.md](TIER3_IMPLEMENTATION.md) - What was built
