"""
Base class for extraction methods.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any


class BaseExtractionMethod(ABC):
    """
    Abstract base class for extraction methods.
    
    All extraction method implementations should inherit from this class
    and implement the extract method.
    """
    
    @abstractmethod
    def extract(self, text: str, field_name: str, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract a field from text using the given configuration.
        
        :param text: Input text to extract from
        :type text: str
        :param field_name: Name of the field to extract
        :type field_name: str
        :param config: Configuration for extraction (pattern, rules, etc.)
        :type config: Dict[str, Any]
        :return: Dictionary with extracted value and metadata
        :rtype: Dict[str, Any]
        """
        pass

