"""
Tesseract OCR engine implementation.
"""

import logging
from typing import Dict, Any, Optional
from io import BytesIO

try:
    import pytesseract
    from PIL import Image
    TESSERACT_AVAILABLE = True
except ImportError:
    TESSERACT_AVAILABLE = False

from airflow_operators.plugins.ocr_engines.base import BaseOCREngine
from airflow_operators.utils.file_handlers import FileHandler

logger = logging.getLogger(__name__)


class TesseractOCREngine(BaseOCREngine):
    """
    Tesseract OCR engine implementation.
    
    Requires tesseract-ocr to be installed on the system.
    """
    
    def __init__(self, **kwargs):
        """Initialize Tesseract OCR engine."""
        if not TESSERACT_AVAILABLE:
            raise ImportError(
                "Tesseract dependencies not available. "
                "Install with: pip install pytesseract Pillow"
            )
        super().__init__(**kwargs)
        self.language = kwargs.get('language', 'eng')
        self.config = kwargs.get('tesseract_config', '')
    
    def extract_text(self, document_data: bytes, file_path: Optional[str] = None) -> Dict[str, Any]:
        """
        Extract text using Tesseract OCR.
        
        :param document_data: Binary data of the document
        :type document_data: bytes
        :param file_path: Optional file path for context
        :type file_path: Optional[str]
        :return: Dictionary with extracted text and metadata
        :rtype: Dict[str, Any]
        """
        logger.info("Extracting text using Tesseract OCR")
        
        file_handler = FileHandler()
        file_type = self._get_file_type(file_path)
        
        # Handle different file types
        if file_type in ['pdf']:
            # Convert PDF to images
            images = file_handler.pdf_to_images(document_data)
            all_text = []
            for i, image in enumerate(images):
                text = pytesseract.image_to_string(
                    image,
                    lang=self.language,
                    config=self.config
                )
                all_text.append(text)
            extracted_text = '\n\n'.join(all_text)
        elif file_type in ['png', 'jpg', 'jpeg', 'tiff', 'bmp']:
            # Direct image processing
            image = Image.open(BytesIO(document_data))
            extracted_text = pytesseract.image_to_string(
                image,
                lang=self.language,
                config=self.config
            )
        else:
            raise ValueError(f"Unsupported file type for Tesseract: {file_type}")
        
        result = {
            'text': extracted_text,
            'engine': 'tesseract',
            'language': self.language,
            'file_path': file_path,
            'confidence': None  # Tesseract doesn't provide confidence by default
        }
        
        logger.info(f"Extracted {len(extracted_text)} characters")
        
        return result

