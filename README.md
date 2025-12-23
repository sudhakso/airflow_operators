# Airflow OCR & Field Extraction Operators

A comprehensive Airflow extension for performing OCR (Optical Character Recognition) on documents and extracting key fields using configurable rules.

## Features

- 🔍 **Multiple OCR Engines**: Support for Tesseract, AWS Textract, Google Vision, and more
- 📋 **Flexible Extraction**: Regex, NLP, template-based, and ML model extraction methods
- 🔌 **Plugin Architecture**: Extensible design for adding new engines and methods
- ☁️ **Cloud Integration**: Native support for S3, GCS, and other cloud storage
- 📊 **Multiple Formats**: Support for PDF, images (PNG, JPG, TIFF), and more
- 🔄 **Modular Design**: Use operators independently or together

## Installation

```bash
pip install -r requirements.txt
pip install -e .
```

## Quick Start

```python
from airflow import DAG
from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from datetime import datetime

with DAG(
    'ocr_extraction_example',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None
) as dag:
    
    ocr = OCROperator(
        task_id='extract_text',
        input_path='s3://bucket/documents/',
        ocr_engine='tesseract'
    )
    
    extract = FieldExtractionOperator(
        task_id='extract_fields',
        input_text=ocr.output,
        extraction_rules='config/rules.yaml'
    )
    
    ocr >> extract
```

## Documentation

See [PROPOSAL.md](PROPOSAL.md) for detailed architecture proposals and design decisions.

## License

MIT

