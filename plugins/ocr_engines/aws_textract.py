"""
AWS Textract OCR engine implementation.
"""

import logging
from typing import Dict, Any, Optional

try:
    import boto3
    from botocore.exceptions import ClientError
    AWS_TEXTRACT_AVAILABLE = True
except ImportError:
    AWS_TEXTRACT_AVAILABLE = False

from airflow_operators.plugins.ocr_engines.base import BaseOCREngine

logger = logging.getLogger(__name__)


class AWSTextractEngine(BaseOCREngine):
    """
    AWS Textract OCR engine implementation.
    
    Requires boto3 and AWS credentials.
    """
    
    def __init__(self, aws_conn_id: Optional[str] = None, region_name: str = 'us-east-1', **kwargs):
        """Initialize AWS Textract engine."""
        if not AWS_TEXTRACT_AVAILABLE:
            raise ImportError(
                "AWS Textract dependencies not available. "
                "Install with: pip install boto3"
            )
        super().__init__(**kwargs)
        self.aws_conn_id = aws_conn_id
        self.region_name = region_name
        
        # Initialize boto3 client
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        if aws_conn_id:
            hook = AwsBaseHook(aws_conn_id=aws_conn_id)
            self.client = hook.get_client_type('textract', region_name=region_name)
        else:
            self.client = boto3.client('textract', region_name=region_name)
    
    def extract_text(self, document_data: bytes, file_path: Optional[str] = None) -> Dict[str, Any]:
        """
        Extract text using AWS Textract.
        
        :param document_data: Binary data of the document
        :type document_data: bytes
        :param file_path: Optional file path for context
        :type file_path: Optional[str]
        :return: Dictionary with extracted text and metadata
        :rtype: Dict[str, Any]
        """
        logger.info("Extracting text using AWS Textract")
        
        try:
            # Call Textract
            response = self.client.detect_document_text(
                Document={'Bytes': document_data}
            )
            
            # Extract text blocks
            text_blocks = []
            for block in response.get('Blocks', []):
                if block['BlockType'] == 'LINE':
                    text_blocks.append(block.get('Text', ''))
            
            extracted_text = '\n'.join(text_blocks)
            
            result = {
                'text': extracted_text,
                'engine': 'aws_textract',
                'file_path': file_path,
                'confidence': response.get('ResponseMetadata', {}).get('HTTPStatusCode') == 200,
                'blocks': len(text_blocks),
                'raw_response': response  # Include full response for advanced use cases
            }
            
            logger.info(f"Extracted {len(extracted_text)} characters from {len(text_blocks)} text blocks")
            
            return result
            
        except ClientError as e:
            logger.error(f"AWS Textract error: {str(e)}")
            raise

