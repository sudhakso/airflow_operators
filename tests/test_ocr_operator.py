"""
Unit tests for OCR Operator.
"""

import pytest
import tempfile
import os
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock
from PIL import Image
import io

from airflow_operators.operators.ocr_operator import OCROperator
from airflow_operators.plugins.ocr_engines.tesseract import TesseractOCREngine


class TestOCROperator:
    """Test cases for OCROperator."""
    
    @pytest.fixture
    def sample_image(self):
        """Create a sample test image."""
        img = Image.new('RGB', (800, 200), color='white')
        # Add some text (simulated)
        return img
    
    @pytest.fixture
    def temp_image_file(self, sample_image):
        """Create a temporary image file."""
        with tempfile.NamedTemporaryFile(suffix='.png', delete=False) as f:
            sample_image.save(f.name, 'PNG')
            yield f.name
        os.unlink(f.name)
    
    @pytest.fixture
    def mock_context(self):
        """Create a mock Airflow context."""
        context = {
            'ti': Mock(),
            'dag': Mock(),
            'task': Mock(),
        }
        context['ti'].xcom_push = Mock()
        return context
    
    def test_ocr_operator_initialization(self):
        """Test OCR operator initialization."""
        op = OCROperator(
            task_id='test_ocr',
            input_path='/tmp/test.png',
            ocr_engine='tesseract'
        )
        assert op.task_id == 'test_ocr'
        assert op.input_path == '/tmp/test.png'
        assert op.ocr_engine_name == 'tesseract'
    
    def test_ocr_operator_invalid_engine(self):
        """Test OCR operator with invalid engine."""
        with pytest.raises(ValueError, match="Unsupported OCR engine"):
            op = OCROperator(
                task_id='test_ocr',
                input_path='/tmp/test.png',
                ocr_engine='invalid_engine'
            )
            op._get_ocr_engine()
    
    @patch('airflow_operators.operators.ocr_operator.TesseractOCREngine')
    @patch('airflow_operators.operators.ocr_operator.FileHandler')
    def test_ocr_operator_execute_local_file(self, mock_file_handler, mock_tesseract, temp_image_file, mock_context):
        """Test OCR operator execution with local file."""
        # Setup mocks
        mock_engine = Mock()
        mock_engine.extract_text.return_value = {
            'text': 'Sample extracted text',
            'engine': 'tesseract'
        }
        mock_tesseract.return_value = mock_engine
        
        mock_handler = Mock()
        mock_handler.is_directory.return_value = False
        mock_file_handler.return_value = mock_handler
        
        # Create operator
        op = OCROperator(
            task_id='test_ocr',
            input_path=temp_image_file,
            ocr_engine='tesseract',
            output_format='json'
        )
        
        # Execute
        result = op.execute(mock_context)
        
        # Assertions
        assert 'text' in result
        assert result['engine'] == 'tesseract'
        mock_engine.extract_text.assert_called_once()
    
    @patch('airflow_operators.operators.ocr_operator.S3Hook')
    @patch('airflow_operators.operators.ocr_operator.TesseractOCREngine')
    def test_ocr_operator_execute_s3_file(self, mock_tesseract, mock_s3_hook, mock_context):
        """Test OCR operator execution with S3 file."""
        # Setup mocks
        mock_engine = Mock()
        mock_engine.extract_text.return_value = {
            'text': 'S3 extracted text',
            'engine': 'tesseract'
        }
        mock_tesseract.return_value = mock_engine
        
        mock_hook = Mock()
        mock_hook.read_key.return_value = b'fake image data'
        mock_s3_hook.return_value = mock_hook
        
        # Create operator
        op = OCROperator(
            task_id='test_ocr',
            input_path='s3://bucket/test.png',
            ocr_engine='tesseract',
            aws_conn_id='aws_default'
        )
        
        # Execute
        result = op.execute(mock_context)
        
        # Assertions
        assert 'text' in result
        mock_hook.read_key.assert_called_once()


class TestTesseractOCREngine:
    """Test cases for Tesseract OCR engine."""
    
    @pytest.fixture
    def sample_image_bytes(self):
        """Create sample image bytes."""
        img = Image.new('RGB', (800, 200), color='white')
        buf = io.BytesIO()
        img.save(buf, format='PNG')
        return buf.getvalue()
    
    @pytest.mark.skipif(
        not os.system('which tesseract > /dev/null 2>&1'),
        reason="Tesseract not installed"
    )
    def test_tesseract_engine_initialization(self):
        """Test Tesseract engine initialization."""
        engine = TesseractOCREngine(language='eng')
        assert engine.language == 'eng'
    
    @pytest.mark.skipif(
        not os.system('which tesseract > /dev/null 2>&1'),
        reason="Tesseract not installed"
    )
    def test_tesseract_extract_text(self, sample_image_bytes):
        """Test Tesseract text extraction."""
        engine = TesseractOCREngine()
        result = engine.extract_text(sample_image_bytes, 'test.png')
        
        assert 'text' in result
        assert 'engine' in result
        assert result['engine'] == 'tesseract'
        assert isinstance(result['text'], str)

