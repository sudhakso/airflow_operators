"""
Field Extraction Operator for extracting structured data from text.
"""

from typing import Optional, Dict, Any, List
from pathlib import Path
import json
import logging
import yaml

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.google.cloud.hooks.gcs import GCSHook

from airflow_operators.plugins.extraction_methods.base import BaseExtractionMethod
from airflow_operators.plugins.extraction_methods.regex import RegexExtractionMethod
from airflow_operators.utils.validators import FieldValidator

logger = logging.getLogger(__name__)


class FieldExtractionOperator(BaseOperator):
    """
    Operator to extract structured fields from text using configurable rules.
    
    :param input_text: Input text to extract fields from. Can be string, dict with 'text' key, or XCom reference
    :type input_text: str or dict
    :param extraction_rules: Path to YAML/JSON file with extraction rules, or dict with rules
    :type extraction_rules: str or dict
    :param extraction_method: Primary extraction method to use ('regex', 'nlp', 'template', 'ml_model')
    :type extraction_method: str
    :param output_path: Optional path to save extraction results
    :type output_path: Optional[str]
    :param output_format: Format for output ('json', 'csv')
    :type output_format: str
    :param aws_conn_id: AWS connection ID for S3 access
    :type aws_conn_id: Optional[str]
    :param gcp_conn_id: GCP connection ID for GCS access
    :type gcp_conn_id: Optional[str]
    """
    
    template_fields = ('input_text', 'extraction_rules', 'output_path')
    
    @apply_defaults
    def __init__(
        self,
        input_text: Any,
        extraction_rules: Any,
        extraction_method: str = 'regex',
        output_path: Optional[str] = None,
        output_format: str = 'json',
        aws_conn_id: Optional[str] = None,
        gcp_conn_id: Optional[str] = None,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_text = input_text
        self.extraction_rules = extraction_rules
        self.extraction_method = extraction_method
        self.output_path = output_path
        self.output_format = output_format
        self.aws_conn_id = aws_conn_id
        self.gcp_conn_id = gcp_conn_id
    
    def _load_rules(self) -> Dict[str, Any]:
        """Load extraction rules from file or dict."""
        if isinstance(self.extraction_rules, dict):
            return self.extraction_rules
        
        # Load from file
        if self.extraction_rules.startswith('s3://'):
            hook = S3Hook(aws_conn_id=self.aws_conn_id)
            bucket, key = self.extraction_rules.replace('s3://', '').split('/', 1)
            content = hook.read_key(key, bucket)
            return yaml.safe_load(content) if key.endswith('.yaml') or key.endswith('.yml') else json.loads(content)
        elif self.extraction_rules.startswith('gs://'):
            hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
            bucket, blob = self.extraction_rules.replace('gs://', '').split('/', 1)
            content = hook.download(bucket_name=bucket, object_name=blob)
            return yaml.safe_load(content) if blob.endswith('.yaml') or blob.endswith('.yml') else json.loads(content)
        else:
            # Local file
            with open(self.extraction_rules, 'r') as f:
                if self.extraction_rules.endswith('.yaml') or self.extraction_rules.endswith('.yml'):
                    return yaml.safe_load(f)
                else:
                    return json.load(f)
    
    def _get_text_from_input(self, context: Dict[str, Any]) -> str:
        """Extract text from input, handling XCom references."""
        if isinstance(self.input_text, str):
            # Check if it's an XCom reference (task_id.output_key format)
            if '.' in self.input_text and not self.input_text.startswith(('s3://', 'gs://', '/', 'http')):
                task_id, output_key = self.input_text.split('.', 1)
                xcom_value = context['ti'].xcom_pull(task_ids=task_id, key=output_key)
                if isinstance(xcom_value, dict):
                    return xcom_value.get('text', str(xcom_value))
                return str(xcom_value)
            return self.input_text
        elif isinstance(self.input_text, dict):
            return self.input_text.get('text', str(self.input_text))
        else:
            return str(self.input_text)
    
    def _get_extraction_method(self, method_name: str) -> BaseExtractionMethod:
        """Initialize and return the appropriate extraction method."""
        method_map = {
            'regex': RegexExtractionMethod,
            # Add more methods here: nlp, template, ml_model
        }
        
        method_class = method_map.get(method_name)
        if not method_class:
            raise ValueError(f"Unsupported extraction method: {method_name}")
        
        return method_class()
    
    def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute field extraction on the input text."""
        logger.info("Starting field extraction")
        
        # Load extraction rules
        rules_config = self._load_rules()
        extraction_rules = rules_config.get('extraction_rules', {})
        output_config = rules_config.get('output', {})
        
        # Get input text
        text = self._get_text_from_input(context)
        logger.info(f"Processing text of length: {len(text)}")
        
        # Initialize extraction method
        extraction_method = self._get_extraction_method(self.extraction_method)
        
        # Extract fields
        extracted_fields = {}
        for field_name, field_config in extraction_rules.items():
            logger.info(f"Extracting field: {field_name}")
            try:
                result = extraction_method.extract(
                    text=text,
                    field_name=field_name,
                    config=field_config
                )
                extracted_fields[field_name] = result
            except Exception as e:
                logger.warning(f"Failed to extract field {field_name}: {str(e)}")
                if field_config.get('required', False):
                    raise
        
        # Validate results
        validator = FieldValidator()
        validation_result = validator.validate(extracted_fields, extraction_rules, output_config)
        
        if validation_result.get('strict', False) and not validation_result.get('valid', True):
            raise ValueError(f"Validation failed: {validation_result.get('errors', [])}")
        
        # Format output
        output_data = {
            'fields': extracted_fields,
            'metadata': {
                'extraction_method': self.extraction_method,
                'validation': validation_result
            }
        }
        
        if output_config.get('include_raw_text', False):
            output_data['raw_text'] = text
        
        # Save to output path if provided
        if self.output_path:
            if self.output_format == 'json':
                output_str = json.dumps(output_data, indent=2)
            elif self.output_format == 'csv':
                # Convert to CSV format
                import csv
                import io
                output = io.StringIO()
                writer = csv.DictWriter(output, fieldnames=['field', 'value', 'confidence'])
                writer.writeheader()
                for field_name, field_data in extracted_fields.items():
                    if isinstance(field_data, dict):
                        writer.writerow({
                            'field': field_name,
                            'value': field_data.get('value', ''),
                            'confidence': field_data.get('confidence', '')
                        })
                    else:
                        writer.writerow({'field': field_name, 'value': str(field_data), 'confidence': ''})
                output_str = output.getvalue()
            else:
                output_str = str(output_data)
            
            # Save to S3, GCS, or local file
            if self.output_path.startswith('s3://'):
                hook = S3Hook(aws_conn_id=self.aws_conn_id)
                bucket, key = self.output_path.replace('s3://', '').split('/', 1)
                hook.load_string(string_data=output_str, key=key, bucket_name=bucket)
            elif self.output_path.startswith('gs://'):
                hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
                bucket, blob = self.output_path.replace('gs://', '').split('/', 1)
                hook.upload(bucket_name=bucket, object_name=blob, data=output_str.encode())
            else:
                # Local file
                Path(self.output_path).parent.mkdir(parents=True, exist_ok=True)
                with open(self.output_path, 'w') as f:
                    f.write(output_str)
            logger.info(f"Extraction results saved to: {self.output_path}")
        
        logger.info("Field extraction completed successfully")
        logger.info(f"Extracted {len(extracted_fields)} fields")
        
        return output_data

