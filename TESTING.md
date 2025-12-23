# Testing Guide

This guide provides instructions for testing the Airflow OCR and Field Extraction operators.

## Prerequisites

1. **Python 3.8+** installed
2. **Airflow 2.5+** installed
3. **Tesseract OCR** installed on your system:
   ```bash
   # Ubuntu/Debian
   sudo apt-get install tesseract-ocr
   
   # macOS
   brew install tesseract
   
   # Verify installation
   tesseract --version
   ```

## Installation

```bash
# Navigate to project directory
cd /home/ubuntu/src/airflow_operators

# Create virtual environment (recommended)
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Install package in development mode
pip install -e .
```

## Test Structure

### 1. Unit Tests

Test individual components in isolation.

#### Run Unit Tests

```bash
# Install test dependencies
pip install pytest pytest-cov pytest-mock

# Run all unit tests
pytest tests/ -v

# Run with coverage
pytest tests/ --cov=airflow_operators --cov-report=html

# Run specific test file
pytest tests/test_ocr_operator.py -v
```

#### Test Files Location

- `tests/test_ocr_operator.py` - OCR operator tests
- `tests/test_field_extraction_operator.py` - Extraction operator tests
- `tests/test_plugins.py` - Plugin tests
- `tests/test_utils.py` - Utility function tests

### 2. Integration Tests

Test operators with Airflow context.

#### Run Integration Tests

```bash
# Set Airflow home (if not already set)
export AIRFLOW_HOME=~/airflow

# Initialize Airflow (first time only)
airflow db init

# Run integration tests
pytest tests/integration/ -v
```

### 3. Manual Testing with DAGs

Test with real Airflow DAGs.

#### Setup Test Environment

```bash
# Set Airflow home
export AIRFLOW_HOME=~/airflow

# Initialize Airflow database (if not done)
airflow db init

# Create admin user (if needed)
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Copy example DAGs to Airflow DAGs folder
cp -r dags/ $AIRFLOW_HOME/dags/

# Start Airflow webserver (in one terminal)
airflow webserver --port 8080

# Start Airflow scheduler (in another terminal)
airflow scheduler
```

#### Access Airflow UI

1. Open browser: http://localhost:8080
2. Login with credentials created above
3. Find DAGs: `ocr_extraction_modular`, `ocr_extraction_combined`, `ocr_extraction_batch`
4. Enable and trigger DAGs

## Test Scenarios

### Scenario 1: Test Tesseract OCR with Local Image

```bash
# Create test directory
mkdir -p /tmp/airflow_ocr_test
cd /tmp/airflow_ocr_test

# Download or create a test image
# Example: Create a simple text image using ImageMagick
convert -size 800x200 xc:white -font Arial -pointsize 24 \
  -draw "text 50,50 'Invoice Number: INV-12345'" \
  -draw "text 50,100 'Date: 2024-01-15'" \
  -draw "text 50,150 'Total: $1,234.56'" \
  test_invoice.png

# Test OCR directly
python3 << EOF
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine
from pathlib import Path

engine = TesseractOCREngine()
with open('test_invoice.png', 'rb') as f:
    data = f.read()
result = engine.extract_text(data, 'test_invoice.png')
print("Extracted text:")
print(result['text'])
EOF
```

### Scenario 2: Test Field Extraction with Regex

```bash
# Create test extraction rules
cat > /tmp/test_rules.yaml << EOF
extraction_rules:
  invoice_number:
    type: regex
    pattern: 'INV-\d+'
    required: true
    
  date:
    type: regex
    pattern: '\d{4}-\d{2}-\d{2}'
    required: true
    
  total:
    type: regex
    pattern: '\$\d+[,.]?\d*'
    required: true

output:
  format: json
  include_confidence: true
EOF

# Test extraction
python3 << EOF
from airflow_operators.plugins.extraction_methods.regex import RegexExtractionMethod
import yaml

text = """
Invoice Number: INV-12345
Date: 2024-01-15
Total: $1,234.56
"""

with open('/tmp/test_rules.yaml', 'r') as f:
    rules = yaml.safe_load(f)

method = RegexExtractionMethod()
for field_name, config in rules['extraction_rules'].items():
    result = method.extract(text, field_name, config)
    print(f"{field_name}: {result['value']}")
EOF
```

### Scenario 3: Test Complete Workflow

```python
# Create test script: test_workflow.py
from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from airflow.models import DagRun, TaskInstance
from datetime import datetime

# Mock context
context = {
    'ti': type('obj', (object,), {
        'xcom_pull': lambda task_ids, key=None: {
            'text': 'Invoice Number: INV-12345\nDate: 2024-01-15\nTotal: $1,234.56',
            'format': 'json'
        }
    })()
}

# Test OCR (with local file)
ocr_op = OCROperator(
    task_id='test_ocr',
    input_path='/tmp/airflow_ocr_test/test_invoice.png',
    ocr_engine='tesseract'
)

ocr_result = ocr_op.execute(context)
print("OCR Result:", ocr_result)

# Test Extraction
extract_op = FieldExtractionOperator(
    task_id='test_extract',
    input_text=ocr_result,
    extraction_rules='/tmp/test_rules.yaml',
    extraction_method='regex'
)

extract_result = extract_op.execute(context)
print("Extraction Result:", extract_result)
```

Run:
```bash
python3 test_workflow.py
```

## Testing Different OCR Engines

### Test Tesseract

```python
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine

engine = TesseractOCREngine(language='eng')
with open('test_image.png', 'rb') as f:
    result = engine.extract_text(f.read(), 'test_image.png')
print(result['text'])
```

### Test AWS Textract (requires AWS credentials)

```bash
# Set AWS credentials
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
export AWS_DEFAULT_REGION=us-east-1

# Or configure via Airflow connection
airflow connections add aws_default \
    --conn-type aws \
    --conn-extra '{"aws_access_key_id": "your_key", "aws_secret_access_key": "your_secret"}'
```

```python
from airflow_operators.plugins.ocr_engines.aws_textract import AWSTextractEngine

engine = AWSTextractEngine(aws_conn_id='aws_default', region_name='us-east-1')
with open('test_document.pdf', 'rb') as f:
    result = engine.extract_text(f.read(), 'test_document.pdf')
print(result['text'])
```

## Testing with Airflow CLI

### Test Individual Tasks

```bash
# Test OCR task
airflow tasks test ocr_extraction_modular extract_text 2024-01-01

# Test extraction task (requires OCR output)
airflow tasks test ocr_extraction_modular extract_fields 2024-01-01
```

### Run DAG

```bash
# Trigger DAG run
airflow dags trigger ocr_extraction_modular

# List DAG runs
airflow dags list-runs -d ocr_extraction_modular

# Check task logs
airflow tasks logs ocr_extraction_modular extract_text 2024-01-01
```

## Test Data

### Create Test Documents

```bash
# Create test directory
mkdir -p tests/fixtures

# Create sample invoice image (requires ImageMagick)
convert -size 800x600 xc:white \
  -font Arial -pointsize 20 \
  -draw "text 50,50 'INVOICE'" \
  -draw "text 50,100 'Invoice Number: INV-2024-001'" \
  -draw "text 50,150 'Date: 2024-01-15'" \
  -draw "text 50,200 'Vendor: Acme Corp'" \
  -draw "text 50,250 'Total Amount: $1,234.56'" \
  -draw "text 50,300 'Email: billing@acme.com'" \
  -draw "text 50,350 'Phone: (555) 123-4567'" \
  tests/fixtures/test_invoice.png

# Create sample PDF (requires LaTeX or other tool)
# Or download sample invoices from the internet
```

## Troubleshooting

### Tesseract Not Found

```bash
# Check if Tesseract is installed
which tesseract
tesseract --version

# If not found, install:
# Ubuntu/Debian
sudo apt-get update
sudo apt-get install tesseract-ocr

# macOS
brew install tesseract
```

### Import Errors

```bash
# Ensure package is installed
pip install -e .

# Check Python path
python3 -c "import airflow_operators; print(airflow_operators.__file__)"
```

### Airflow Connection Issues

```bash
# List connections
airflow connections list

# Add missing connections
airflow connections add aws_default --conn-type aws
airflow connections add gcp_default --conn-type google_cloud_platform
```

### Permission Issues

```bash
# Fix Airflow directory permissions
chmod -R 755 ~/airflow
```

## Continuous Testing

### Run Tests in CI/CD

```yaml
# Example GitHub Actions workflow
name: Tests
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      - uses: actions/setup-python@v2
        with:
          python-version: '3.9'
      - name: Install Tesseract
        run: sudo apt-get install -y tesseract-ocr
      - name: Install dependencies
        run: |
          pip install -r requirements.txt
          pip install pytest pytest-cov
      - name: Run tests
        run: pytest tests/ -v --cov=airflow_operators
```

## Performance Testing

### Benchmark OCR Engines

```python
import time
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine

engine = TesseractOCREngine()
with open('test_document.pdf', 'rb') as f:
    data = f.read()

start = time.time()
result = engine.extract_text(data, 'test_document.pdf')
elapsed = time.time() - start

print(f"Processing time: {elapsed:.2f} seconds")
print(f"Text length: {len(result['text'])} characters")
print(f"Speed: {len(result['text'])/elapsed:.0f} chars/sec")
```

## Next Steps

1. Run unit tests: `pytest tests/ -v`
2. Create test documents in `tests/fixtures/`
3. Test with Airflow UI
4. Add more test cases for your specific use cases
5. Test with production-like data volumes

