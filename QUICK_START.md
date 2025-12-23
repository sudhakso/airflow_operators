# Quick Start Guide

## Installation

```bash
# Install dependencies
pip install -r requirements.txt

# Install package in development mode
pip install -e .
```

## Basic Usage

### Option 1: Modular Approach (Recommended)

```python
from airflow import DAG
from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from datetime import datetime

with DAG('my_ocr_dag', start_date=datetime(2024, 1, 1)) as dag:
    # Step 1: Extract text using OCR
    ocr = OCROperator(
        task_id='extract_text',
        input_path='s3://bucket/documents/invoice.pdf',
        ocr_engine='tesseract'
    )
    
    # Step 2: Extract structured fields
    extract = FieldExtractionOperator(
        task_id='extract_fields',
        input_text='{{ ti.xcom_pull(task_ids="extract_text") }}',
        extraction_rules='config/rules.yaml'
    )
    
    ocr >> extract
```

### Option 2: Combined Operator

```python
from airflow import DAG
from airflow_operators.operators.ocr_field_extraction_operator import OCRFieldExtractionOperator
from datetime import datetime

with DAG('my_ocr_dag', start_date=datetime(2024, 1, 1)) as dag:
    process = OCRFieldExtractionOperator(
        task_id='process_document',
        input_path='s3://bucket/documents/invoice.pdf',
        extraction_rules='config/rules.yaml',
        ocr_engine='tesseract'
    )
```

## Configuration

### Extraction Rules (YAML)

Create a `rules.yaml` file:

```yaml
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
    pattern: '\$\d+\.\d{2}'
    required: true

output:
  format: json
  include_confidence: true
```

## Supported OCR Engines

- **tesseract**: Open source, local processing
- **aws_textract**: AWS cloud service (requires AWS credentials)
- **google_vision**: Google Cloud Vision API (requires GCP credentials)

## Supported Extraction Methods

- **regex**: Pattern-based extraction (currently implemented)
- **nlp**: Named Entity Recognition (planned)
- **template**: Fixed-position extraction (planned)
- **ml_model**: Custom ML models (planned)

## Examples

See `dags/example_ocr_extraction_dag.py` for complete examples including:
- Modular two-stage processing
- Combined operator usage
- Batch processing

## Next Steps

1. Review [PROPOSAL.md](PROPOSAL.md) for architecture details
2. Customize extraction rules for your use case
3. Add custom OCR engines or extraction methods as needed

