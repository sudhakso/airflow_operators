"""
Base class for OCR engines.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, Optional


class BaseOCREngine(ABC):
    """
    Abstract base class for OCR engines.
    
    All OCR engine implementations should inherit from this class
    and implement the extract_text method.
    """
    
    def __init__(self, **kwargs):
        """Initialize the OCR engine with configuration."""
        self.config = kwargs
    
    @abstractmethod
    def extract_text(self, document_data: bytes, file_path: Optional[str] = None) -> Dict[str, Any]:
        """
        Extract text from document.
        
        :param document_data: Binary data of the document
        :type document_data: bytes
        :param file_path: Optional file path for context
        :type file_path: Optional[str]
        :return: Dictionary with extracted text and metadata
        :rtype: Dict[str, Any]
        """
        pass
    
    def _get_file_type(self, file_path: Optional[str] = None) -> str:
        """Determine file type from path or content."""
        if file_path:
            return file_path.split('.')[-1].lower()
        return 'unknown'

