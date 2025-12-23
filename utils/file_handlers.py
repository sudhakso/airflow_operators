"""
File handling utilities for various document formats.
"""

import logging
from typing import List, Optional
from pathlib import Path
from io import BytesIO

try:
    from PIL import Image
    PIL_AVAILABLE = True
except ImportError:
    PIL_AVAILABLE = False

try:
    import pdfplumber
    PDFPLUMBER_AVAILABLE = True
except ImportError:
    PDFPLUMBER_AVAILABLE = False

try:
    from PyPDF2 import PdfReader
    PYPDF2_AVAILABLE = True
except ImportError:
    PYPDF2_AVAILABLE = False

logger = logging.getLogger(__name__)


class FileHandler:
    """Utility class for handling different file formats."""
    
    def is_directory(self, path: str) -> bool:
        """Check if path is a directory."""
        if path.startswith(('s3://', 'gs://')):
            # For cloud storage, assume it's a directory if it ends with /
            return path.endswith('/')
        return Path(path).is_dir()
    
    def list_files(self, directory_path: str) -> List[str]:
        """List files in a directory."""
        if directory_path.startswith(('s3://', 'gs://')):
            # Cloud storage listing would need to be implemented
            raise NotImplementedError("Cloud storage directory listing not yet implemented")
        return [str(p) for p in Path(directory_path).rglob('*') if p.is_file()]
    
    def pdf_to_images(self, pdf_data: bytes) -> List[Image.Image]:
        """
        Convert PDF to list of PIL Images.
        
        :param pdf_data: PDF file bytes
        :type pdf_data: bytes
        :return: List of PIL Images
        :rtype: List[Image.Image]
        """
        if not PIL_AVAILABLE:
            raise ImportError("PIL/Pillow not available")
        
        images = []
        
        # Try pdfplumber first (better quality)
        if PDFPLUMBER_AVAILABLE:
            try:
                pdf = pdfplumber.open(BytesIO(pdf_data))
                for page in pdf.pages:
                    # Convert page to image
                    # Note: pdfplumber doesn't directly convert to image,
                    # so we fall back to PyPDF2 for this
                    pass
                pdf.close()
            except Exception as e:
                logger.warning(f"pdfplumber failed: {e}, trying PyPDF2")
        
        # Fall back to PyPDF2
        if PYPDF2_AVAILABLE:
            try:
                from pdf2image import convert_from_bytes
                images = convert_from_bytes(pdf_data)
            except ImportError:
                logger.warning("pdf2image not available, cannot convert PDF to images")
                raise ImportError("pdf2image required for PDF processing. Install with: pip install pdf2image")
            except Exception as e:
                logger.error(f"Failed to convert PDF to images: {e}")
                raise
        
        return images
    
    def get_file_type(self, file_path: str) -> str:
        """Get file extension from path."""
        return Path(file_path).suffix.lower().lstrip('.')

