"""
OCR Engine plugins.
"""

from airflow_operators.plugins.ocr_engines.base import BaseOCREngine
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine

__all__ = ['BaseOCREngine', 'TesseractOCREngine']

