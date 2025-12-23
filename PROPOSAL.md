# Airflow OCR & Field Extraction Extension - Proposals

## Overview
This document outlines proposals for building an Airflow extension that performs OCR (Optical Character Recognition) on documents and applies extraction rules to detect key fields.

## Architecture Proposals

### Proposal 1: Modular Two-Stage Approach (Recommended)
**Structure:**
- **OCR Operator**: Handles document processing and text extraction
- **Field Extraction Operator**: Applies rules to extract structured data
- **Separate, composable operators** that can be used independently or together

**Advantages:**
- Flexibility: Can use OCR output from other sources
- Reusability: Extraction operator can work on pre-extracted text
- Testability: Each component can be tested independently
- Scalability: Can process OCR and extraction in separate tasks/nodes

**Use Case:**
```python
ocr_task = OCROperator(
    task_id='extract_text',
    input_path='s3://bucket/documents/',
    output_path='s3://bucket/ocr_output/',
    ocr_engine='tesseract'
)

extract_task = FieldExtractionOperator(
    task_id='extract_fields',
    input_text=ocr_task.output,
    extraction_rules='config/rules.yaml'
)
```

---

### Proposal 2: Integrated Single Operator
**Structure:**
- **Combined OCR + Extraction Operator**: Single operator that does both steps
- All-in-one solution for common workflows

**Advantages:**
- Simplicity: Single operator for end-to-end processing
- Less configuration: One operator to configure
- Atomic operation: OCR and extraction happen together

**Use Case:**
```python
process_task = OCRFieldExtractionOperator(
    task_id='process_document',
    input_path='s3://bucket/documents/',
    ocr_engine='tesseract',
    extraction_rules='config/rules.yaml',
    output_format='json'
)
```

---

### Proposal 3: Plugin-Based Architecture
**Structure:**
- **Base OCR Operator** with plugin support for different OCR engines
- **Base Extraction Operator** with plugin support for different extraction methods
- **Extensible framework** for adding new engines/methods

**Advantages:**
- Extensibility: Easy to add new OCR engines or extraction methods
- Maintainability: Clear separation of concerns
- Community contributions: Others can contribute plugins

**Use Case:**
```python
ocr_task = OCROperator(
    task_id='extract_text',
    input_path='s3://bucket/documents/',
    ocr_engine='aws_textract',  # Plugin-based
    engine_config={'region': 'us-east-1'}
)

extract_task = FieldExtractionOperator(
    task_id='extract_fields',
    input_text=ocr_task.output,
    extraction_method='regex',  # Plugin-based
    rules_config='config/rules.yaml'
)
```

---

## OCR Engine Support

### Supported Engines (Proposed)
1. **Tesseract OCR** (Open source, local)
   - Pros: Free, no API costs, good for simple documents
   - Cons: Requires installation, may need preprocessing

2. **AWS Textract** (Cloud service)
   - Pros: High accuracy, handles complex layouts, tables
   - Cons: Cost per page, requires AWS credentials

3. **Google Cloud Vision API** (Cloud service)
   - Pros: Good accuracy, supports many languages
   - Cons: Cost per page, requires GCP credentials

4. **Azure Computer Vision** (Cloud service)
   - Pros: Good integration with Azure ecosystem
   - Cons: Cost per page, requires Azure credentials

5. **EasyOCR** (Open source, Python-based)
   - Pros: Easy to use, supports 80+ languages
   - Cons: Slower, requires GPU for best performance

---

## Extraction Rule Types

### 1. Regex-Based Extraction
- Pattern matching for structured data
- Good for: Dates, IDs, phone numbers, emails
- Example: `\d{4}-\d{2}-\d{2}` for dates

### 2. NLP-Based Extraction
- Named Entity Recognition (NER)
- Good for: Names, organizations, locations
- Libraries: spaCy, NLTK, transformers

### 3. Template-Based Extraction
- Fixed-position extraction
- Good for: Forms, invoices with known layouts
- Example: Extract field at coordinates (x, y)

### 4. ML Model-Based Extraction
- Custom trained models
- Good for: Complex, domain-specific extraction
- Example: Fine-tuned BERT for invoice fields

### 5. Rule Engine (Drools-like)
- Complex business rules
- Good for: Multi-condition extraction logic
- Example: If field X contains Y, then extract Z

---

## Implementation Recommendations

### Recommended Approach: **Proposal 1 (Modular Two-Stage) + Proposal 3 (Plugin-Based)**

**Why:**
- Best of both worlds: Modularity + Extensibility
- Industry standard pattern for Airflow operators
- Allows gradual adoption and customization

### Project Structure
```
airflow_operators/
├── operators/
│   ├── __init__.py
│   ├── ocr_operator.py          # Base OCR operator
│   ├── field_extraction_operator.py  # Base extraction operator
│   └── ocr_field_extraction_operator.py  # Combined operator (optional)
├── plugins/
│   ├── ocr_engines/
│   │   ├── __init__.py
│   │   ├── base.py              # Base OCR engine interface
│   │   ├── tesseract.py
│   │   ├── aws_textract.py
│   │   ├── google_vision.py
│   │   └── easyocr.py
│   └── extraction_methods/
│       ├── __init__.py
│       ├── base.py              # Base extraction method interface
│       ├── regex.py
│       ├── nlp.py
│       ├── template.py
│       └── ml_model.py
├── utils/
│   ├── __init__.py
│   ├── file_handlers.py         # Handle PDF, images, etc.
│   └── validators.py            # Validate extracted fields
├── config/
│   └── example_rules.yaml       # Example extraction rules
├── tests/
│   ├── test_ocr_operator.py
│   ├── test_extraction_operator.py
│   └── fixtures/
├── requirements.txt
├── setup.py
└── README.md
```

### Key Features to Implement

1. **XCom Integration**
   - Pass OCR results between tasks
   - Support for large outputs (S3, GCS)

2. **Error Handling**
   - Retry logic for API failures
   - Graceful degradation
   - Detailed error logging

3. **Progress Tracking**
   - Logging OCR progress
   - Extraction statistics
   - Success/failure metrics

4. **Configuration Management**
   - YAML/JSON rule files
   - Environment-based configs
   - Airflow Variable/Connection integration

5. **Output Formats**
   - JSON (structured)
   - CSV (tabular)
   - Custom formats

6. **Batch Processing**
   - Process multiple documents
   - Parallel processing support
   - Task groups for large batches

---

## Example DAG Structure

```python
from airflow import DAG
from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from datetime import datetime

with DAG(
    'ocr_field_extraction',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None
) as dag:
    
    # Stage 1: OCR
    ocr_task = OCROperator(
        task_id='extract_text_from_documents',
        input_path='s3://my-bucket/documents/',
        output_path='s3://my-bucket/ocr_output/',
        ocr_engine='aws_textract',
        aws_conn_id='aws_default'
    )
    
    # Stage 2: Field Extraction
    extract_task = FieldExtractionOperator(
        task_id='extract_key_fields',
        input_text=ocr_task.output,
        extraction_rules='s3://my-bucket/config/rules.yaml',
        extraction_method='regex',
        output_format='json',
        output_path='s3://my-bucket/extracted_fields/'
    )
    
    ocr_task >> extract_task
```

---

## Next Steps

1. **Phase 1: Core Operators**
   - Implement base OCR operator with Tesseract
   - Implement base extraction operator with regex
   - Basic file handling (PDF, images)

2. **Phase 2: Cloud Integration**
   - Add AWS Textract support
   - Add Google Vision support
   - S3/GCS integration

3. **Phase 3: Advanced Extraction**
   - NLP-based extraction
   - Template-based extraction
   - ML model integration

4. **Phase 4: Production Features**
   - Comprehensive error handling
   - Monitoring and metrics
   - Documentation and examples

---

## Technology Stack Recommendations

- **OCR Libraries:**
  - pytesseract (Tesseract wrapper)
  - boto3 (AWS Textract)
  - google-cloud-vision (Google Vision)
  - easyocr

- **Extraction Libraries:**
  - regex (built-in)
  - spaCy (NLP)
  - transformers (ML models)
  - PyYAML (rule configuration)

- **File Handling:**
  - PyPDF2 or pdfplumber (PDF)
  - Pillow (images)
  - boto3 (S3)
  - google-cloud-storage (GCS)

- **Testing:**
  - pytest
  - pytest-airflow
  - moto (AWS mocking)

