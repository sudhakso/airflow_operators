"""
Combined OCR and Field Extraction Operator.
"""

from typing import Optional, Dict, Any
import logging

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator

logger = logging.getLogger(__name__)


class OCRFieldExtractionOperator(BaseOperator):
    """
    Combined operator that performs OCR and field extraction in a single task.
    
    This operator combines OCROperator and FieldExtractionOperator for convenience.
    For more control, use the operators separately.
    
    :param input_path: Path to input document(s)
    :type input_path: str
    :param ocr_engine: OCR engine to use
    :type ocr_engine: str
    :param extraction_rules: Path to extraction rules file or dict
    :type extraction_rules: str or dict
    :param extraction_method: Extraction method to use
    :type extraction_method: str
    :param output_path: Optional path to save results
    :type output_path: Optional[str]
    :param output_format: Format for output ('json', 'csv')
    :type output_format: str
    :param ocr_engine_config: Additional config for OCR engine
    :type ocr_engine_config: Optional[Dict[str, Any]]
    :param aws_conn_id: AWS connection ID
    :type aws_conn_id: Optional[str]
    :param gcp_conn_id: GCP connection ID
    :type gcp_conn_id: Optional[str]
    """
    
    template_fields = ('input_path', 'extraction_rules', 'output_path', 'ocr_engine_config')
    
    @apply_defaults
    def __init__(
        self,
        input_path: str,
        extraction_rules: Any,
        ocr_engine: str = 'tesseract',
        extraction_method: str = 'regex',
        output_path: Optional[str] = None,
        output_format: str = 'json',
        ocr_engine_config: Optional[Dict[str, Any]] = None,
        aws_conn_id: Optional[str] = None,
        gcp_conn_id: Optional[str] = None,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.input_path = input_path
        self.extraction_rules = extraction_rules
        self.ocr_engine = ocr_engine
        self.extraction_method = extraction_method
        self.output_path = output_path
        self.output_format = output_format
        self.ocr_engine_config = ocr_engine_config or {}
        self.aws_conn_id = aws_conn_id
        self.gcp_conn_id = gcp_conn_id
    
    def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute OCR and field extraction."""
        logger.info("Starting combined OCR and field extraction")
        
        # Step 1: Perform OCR
        ocr_op = OCROperator(
            task_id=f"{self.task_id}_ocr",
            input_path=self.input_path,
            ocr_engine=self.ocr_engine,
            engine_config=self.ocr_engine_config,
            aws_conn_id=self.aws_conn_id,
            gcp_conn_id=self.gcp_conn_id,
            output_format='json',
            dag=self.dag
        )
        
        ocr_result = ocr_op.execute(context)
        
        # Step 2: Extract fields from OCR result
        extract_op = FieldExtractionOperator(
            task_id=f"{self.task_id}_extract",
            input_text=ocr_result,
            extraction_rules=self.extraction_rules,
            extraction_method=self.extraction_method,
            output_path=self.output_path,
            output_format=self.output_format,
            aws_conn_id=self.aws_conn_id,
            gcp_conn_id=self.gcp_conn_id,
            dag=self.dag
        )
        
        extraction_result = extract_op.execute(context)
        
        # Combine results
        combined_result = {
            'ocr': ocr_result,
            'extraction': extraction_result
        }
        
        logger.info("Combined OCR and field extraction completed successfully")
        
        return combined_result

