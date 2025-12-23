"""
OCR Operator for extracting text from documents.
"""

from typing import Optional, Dict, Any, List
from pathlib import Path
import json
import logging

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.google.cloud.hooks.gcs import GCSHook

from airflow_operators.plugins.ocr_engines.base import BaseOCREngine
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine
from airflow_operators.plugins.ocr_engines.aws_textract import AWSTextractEngine
from airflow_operators.utils.file_handlers import FileHandler

logger = logging.getLogger(__name__)


class OCROperator(BaseOperator):
    """
    Operator to perform OCR on documents.
    
    :param input_path: Path to input document(s). Can be local path, S3 URI, or GCS URI
    :type input_path: str
    :param output_path: Optional path to save OCR results. If not provided, returns via XCom
    :type output_path: Optional[str]
    :param ocr_engine: OCR engine to use ('tesseract', 'aws_textract', 'google_vision', 'easyocr')
    :type ocr_engine: str
    :param engine_config: Additional configuration for the OCR engine
    :type engine_config: Optional[Dict[str, Any]]
    :param aws_conn_id: AWS connection ID for AWS Textract (if using AWS)
    :type aws_conn_id: Optional[str]
    :param gcp_conn_id: GCP connection ID for Google Vision (if using GCP)
    :type gcp_conn_id: Optional[str]
    :param output_format: Format for OCR output ('text', 'json', 'hocr')
    :type output_format: str
    """
    
    template_fields = ('input_path', 'output_path', 'engine_config')
    
    @apply_defaults
    def __init__(
        self,
        input_path: str,
        output_path: Optional[str] = None,
        ocr_engine: str = 'tesseract',
        engine_config: Optional[Dict[str, Any]] = None,
        aws_conn_id: Optional[str] = None,
        gcp_conn_id: Optional[str] = None,
        output_format: str = 'json',
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_path = input_path
        self.output_path = output_path
        self.ocr_engine_name = ocr_engine
        self.engine_config = engine_config or {}
        self.aws_conn_id = aws_conn_id
        self.gcp_conn_id = gcp_conn_id
        self.output_format = output_format
        
    def _get_ocr_engine(self) -> BaseOCREngine:
        """Initialize and return the appropriate OCR engine."""
        engine_map = {
            'tesseract': TesseractOCREngine,
            'aws_textract': lambda: AWSTextractEngine(
                aws_conn_id=self.aws_conn_id,
                **self.engine_config
            ),
            # Add more engines here
        }
        
        engine_class = engine_map.get(self.ocr_engine_name)
        if not engine_class:
            raise ValueError(f"Unsupported OCR engine: {self.ocr_engine_name}")
        
        if callable(engine_class):
            return engine_class()
        else:
            return engine_class(**self.engine_config)
    
    def _load_document(self, file_path: str) -> bytes:
        """Load document from local path, S3, or GCS."""
        if file_path.startswith('s3://'):
            hook = S3Hook(aws_conn_id=self.aws_conn_id)
            bucket, key = file_path.replace('s3://', '').split('/', 1)
            return hook.read_key(key, bucket)
        elif file_path.startswith('gs://'):
            hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
            bucket, blob = file_path.replace('gs://', '').split('/', 1)
            return hook.download(bucket_name=bucket, object_name=blob)
        else:
            # Local file
            with open(file_path, 'rb') as f:
                return f.read()
    
    def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute OCR on the input document(s)."""
        logger.info(f"Starting OCR processing with engine: {self.ocr_engine_name}")
        logger.info(f"Input path: {self.input_path}")
        
        # Initialize OCR engine
        ocr_engine = self._get_ocr_engine()
        
        # Handle file input
        file_handler = FileHandler()
        
        # Check if input is a single file or directory
        if file_handler.is_directory(self.input_path):
            files = file_handler.list_files(self.input_path)
            results = {}
            for file_path in files:
                logger.info(f"Processing file: {file_path}")
                document_data = self._load_document(file_path)
                result = ocr_engine.extract_text(document_data, file_path)
                results[file_path] = result
        else:
            # Single file
            document_data = self._load_document(self.input_path)
            results = ocr_engine.extract_text(document_data, self.input_path)
        
        # Format output
        if self.output_format == 'json':
            output = json.dumps(results, indent=2) if isinstance(results, dict) else results
        elif self.output_format == 'text':
            if isinstance(results, dict):
                output = '\n\n'.join([f"File: {k}\n{v.get('text', '')}" for k, v in results.items()])
            else:
                output = results.get('text', '') if isinstance(results, dict) else str(results)
        else:
            output = results
        
        # Save to output path if provided
        if self.output_path:
            if self.output_path.startswith('s3://'):
                hook = S3Hook(aws_conn_id=self.aws_conn_id)
                bucket, key = self.output_path.replace('s3://', '').split('/', 1)
                hook.load_string(
                    string_data=output if isinstance(output, str) else json.dumps(output),
                    key=key,
                    bucket_name=bucket
                )
            elif self.output_path.startswith('gs://'):
                hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
                bucket, blob = self.output_path.replace('gs://', '').split('/', 1)
                hook.upload(
                    bucket_name=bucket,
                    object_name=blob,
                    data=output.encode() if isinstance(output, str) else json.dumps(output).encode()
                )
            else:
                # Local file
                Path(self.output_path).parent.mkdir(parents=True, exist_ok=True)
                with open(self.output_path, 'w') as f:
                    f.write(output if isinstance(output, str) else json.dumps(output))
            logger.info(f"OCR results saved to: {self.output_path}")
        
        logger.info("OCR processing completed successfully")
        
        # Return results via XCom
        return {
            'text': output if isinstance(output, str) else results,
            'format': self.output_format,
            'engine': self.ocr_engine_name,
            'output_path': self.output_path
        }

