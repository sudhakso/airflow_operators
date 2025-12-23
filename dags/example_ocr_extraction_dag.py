"""
Example DAG demonstrating OCR and field extraction operators.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from airflow_operators.operators.ocr_field_extraction_operator import OCRFieldExtractionOperator

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Example 1: Two-stage approach (Modular)
with DAG(
    'ocr_extraction_modular',
    default_args=default_args,
    description='OCR and field extraction using separate operators',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ocr', 'extraction', 'modular'],
) as dag_modular:
    
    # Stage 1: OCR
    ocr_task = OCROperator(
        task_id='extract_text',
        input_path='s3://my-bucket/documents/invoice.pdf',
        output_path='s3://my-bucket/ocr_output/invoice_ocr.json',
        ocr_engine='tesseract',
        engine_config={'language': 'eng'},
        output_format='json',
        aws_conn_id='aws_default',
    )
    
    # Stage 2: Field Extraction
    extract_task = FieldExtractionOperator(
        task_id='extract_fields',
        input_text='{{ ti.xcom_pull(task_ids="extract_text") }}',
        extraction_rules='s3://my-bucket/config/extraction_rules.yaml',
        extraction_method='regex',
        output_path='s3://my-bucket/extracted_fields/invoice_fields.json',
        output_format='json',
        aws_conn_id='aws_default',
    )
    
    ocr_task >> extract_task


# Example 2: Combined operator (All-in-one)
with DAG(
    'ocr_extraction_combined',
    default_args=default_args,
    description='OCR and field extraction using combined operator',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ocr', 'extraction', 'combined'],
) as dag_combined:
    
    process_task = OCRFieldExtractionOperator(
        task_id='process_document',
        input_path='s3://my-bucket/documents/invoice.pdf',
        extraction_rules='s3://my-bucket/config/extraction_rules.yaml',
        ocr_engine='aws_textract',
        extraction_method='regex',
        output_path='s3://my-bucket/results/invoice_processed.json',
        output_format='json',
        ocr_engine_config={'region_name': 'us-east-1'},
        aws_conn_id='aws_default',
    )


# Example 3: Batch processing
with DAG(
    'ocr_extraction_batch',
    default_args=default_args,
    description='Batch processing of multiple documents',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ocr', 'extraction', 'batch'],
) as dag_batch:
    
    from airflow.utils.task_group import TaskGroup
    
    # Process multiple documents
    documents = [
        's3://my-bucket/documents/doc1.pdf',
        's3://my-bucket/documents/doc2.pdf',
        's3://my-bucket/documents/doc3.pdf',
    ]
    
    with TaskGroup('process_documents') as process_group:
        for i, doc_path in enumerate(documents):
            ocr_task = OCROperator(
                task_id=f'ocr_doc_{i+1}',
                input_path=doc_path,
                ocr_engine='tesseract',
                output_format='json',
            )
            
            extract_task = FieldExtractionOperator(
                task_id=f'extract_doc_{i+1}',
                input_text=f'{{{{ ti.xcom_pull(task_ids="process_documents.ocr_doc_{i+1}") }}}}',
                extraction_rules='config/example_rules.yaml',
                extraction_method='regex',
            )
            
            ocr_task >> extract_task

