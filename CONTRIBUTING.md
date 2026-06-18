# Contributing to Feature Store

## Code of Conduct

- Be respectful and inclusive
- Provide constructive feedback
- Help others learn and improve

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/yourusername/feature-store.git`
3. Create a virtual environment: `python -m venv venv`
4. Activate: `source venv/bin/activate` (Linux/Mac) or `venv\Scripts\activate` (Windows)
5. Install dependencies: `pip install -r requirements.txt`
6. Create a branch: `git checkout -b feature/your-feature-name`

## Development Workflow

### Code Quality

All code must pass quality checks:

```bash
# Format code
black src/ tests/

# Check style
flake8 src/ tests/

# Type checking
mypy src/ --ignore-missing-imports

# Run tests
pytest tests/ -v --cov=src
```

### Writing Tests

- Write tests for new features
- Maintain 80%+ code coverage
- Use descriptive test names
- Group related tests in classes

Example:
```python
def test_validator_schema_validation_success():
    """Test schema validation with valid schema."""
    data = [("Alice", 50)]
    df = spark.createDataFrame(data, ["user_id", "amount"])
    
    validator = DataValidator()
    result = validator.validate_schema(df, ["user_id", "amount"])
    
    assert result is True
```

### Documentation

- Update README for user-facing changes
- Add docstrings to all functions and classes
- Document new utilities in ARCHITECTURE.md
- Include examples for complex features

Example docstring:
```python
def my_function(param1: str, param2: int) -> Dict[str, Any]:
    """
    Brief description of what the function does.
    
    Longer description explaining the purpose, behavior,
    and any important details.
    
    Args:
        param1: Description of param1
        param2: Description of param2
    
    Returns:
        Description of return value
    
    Raises:
        ValueError: When validation fails
    """
    pass
```

## Pull Request Process

1. Create a branch with a descriptive name
   - `feature/add-monitoring` for features
   - `fix/null-check-bug` for fixes
   - `docs/update-readme` for documentation

2. Make focused changes (not too large)

3. Push to your fork and open a PR

4. PR description should include:
   - What changes you made
   - Why you made these changes
   - How to test the changes
   - Any related issues

5. Ensure all checks pass:
   - ✅ Code quality
   - ✅ Tests pass
   - ✅ Documentation updated

6. At least one maintainer approval required

## Reporting Issues

When reporting bugs, include:
- **Description**: What's the problem?
- **Steps to Reproduce**: How can someone reproduce it?
- **Expected Behavior**: What should happen?
- **Actual Behavior**: What actually happens?
- **Environment**: Python version, OS, Spark version
- **Logs**: Relevant error messages

## Suggesting Features

When suggesting features:
- Explain the use case
- Describe the desired behavior
- Provide examples if possible
- Consider implementation complexity

## Development Tips

### Debugging

```python
# Enable debug logging
logger = setup_logger(__name__, log_level="DEBUG")

# Add breakpoints in tests
import pdb; pdb.set_trace()

# Check DataFrame contents
df.show()
df.printSchema()
```

### Testing

```bash
# Run single test
pytest tests/test_utils.py::TestConfigLoader::test_get_project_name -v

# Run with print statements
pytest tests/ -v -s

# Run specific markers
pytest tests/ -m "not slow"
```

### Performance

```python
# Time an operation
import time
start = time.time()
# operation
duration = time.time() - start
logger.info(f"Operation took {duration:.2f} seconds")

# Profile code
import cProfile
cProfile.run('my_function()')
```

## Code Style

- **Language**: Python 3.10+
- **Formatter**: Black (line length: 88)
- **Linter**: flake8
- **Type Hints**: Use type annotations
- **Docstrings**: Google style

Example:
```python
from typing import Dict, List, Optional
import logging

logger = logging.getLogger(__name__)

class FeatureProcessor:
    """Processes features with validation."""
    
    def __init__(self, config: Dict[str, Any]):
        """Initialize processor with config."""
        self.config = config
    
    def process(
        self,
        data: pd.DataFrame,
        columns: List[str],
        validate: bool = True
    ) -> Optional[pd.DataFrame]:
        """
        Process data with validation.
        
        Args:
            data: Input DataFrame
            columns: Columns to process
            validate: Whether to validate
        
        Returns:
            Processed DataFrame or None if failed
        """
        try:
            if validate:
                self._validate(data, columns)
            
            result = self._transform(data, columns)
            logger.info(f"Processed {len(result)} rows")
            return result
        
        except Exception as e:
            logger.error(f"Processing failed: {str(e)}", exc_info=True)
            return None
    
    def _validate(self, data: pd.DataFrame, columns: List[str]) -> None:
        """Validate input data."""
        for col in columns:
            if col not in data.columns:
                raise ValueError(f"Column {col} not found")
    
    def _transform(self, data: pd.DataFrame, columns: List[str]) -> pd.DataFrame:
        """Apply transformations."""
        return data[columns]
```

## Commit Messages

Follow conventional commits:

```
type(scope): subject

body (if needed)

footer (if needed)
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation
- `test`: Tests
- `refactor`: Code refactoring
- `perf`: Performance improvement
- `chore`: Build, dependencies

Examples:
```
feat(validator): add duplicate detection

fix(logger): correct timestamp formatting

docs(readme): update quick start guide

test(scd): add type 2 merge tests
```

## Need Help?

- 📖 Check [README.md](README.md)
- 🏗️ Review [ARCHITECTURE.md](ARCHITECTURE.md)
- 🐛 Search [Issues](https://github.com/yourusername/feature-store/issues)
- 💬 Start a [Discussion](https://github.com/yourusername/feature-store/discussions)

---

Thank you for contributing! 🎉
