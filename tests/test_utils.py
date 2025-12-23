"""
Unit tests for utility functions.
"""

import pytest
from unittest.mock import Mock, patch
from pathlib import Path

from airflow_operators.utils.file_handlers import FileHandler
from airflow_operators.utils.validators import FieldValidator


class TestFileHandler:
    """Test cases for FileHandler."""
    
    def test_is_directory_local_path(self, tmp_path):
        """Test directory detection for local paths."""
        handler = FileHandler()
        
        # Create a directory
        test_dir = tmp_path / 'test_dir'
        test_dir.mkdir()
        
        assert handler.is_directory(str(test_dir)) is True
        
        # Create a file
        test_file = tmp_path / 'test_file.txt'
        test_file.write_text('test')
        
        assert handler.is_directory(str(test_file)) is False
    
    def test_is_directory_s3_path(self):
        """Test directory detection for S3 paths."""
        handler = FileHandler()
        
        assert handler.is_directory('s3://bucket/path/') is True
        assert handler.is_directory('s3://bucket/path/file.txt') is False
    
    def test_get_file_type(self):
        """Test file type detection."""
        handler = FileHandler()
        
        assert handler.get_file_type('document.pdf') == 'pdf'
        assert handler.get_file_type('image.png') == 'png'
        assert handler.get_file_type('file.jpg') == 'jpg'


class TestFieldValidator:
    """Test cases for FieldValidator."""
    
    def test_validate_required_fields_present(self):
        """Test validation when all required fields are present."""
        validator = FieldValidator()
        
        extracted_fields = {
            'invoice_number': {'value': 'INV-123'},
            'date': {'value': '2024-01-15'}
        }
        
        rules = {
            'invoice_number': {'required': True},
            'date': {'required': True}
        }
        
        output_config = {'validation': {'strict': False}}
        
        result = validator.validate(extracted_fields, rules, output_config)
        
        assert result['valid'] is True
        assert len(result['errors']) == 0
    
    def test_validate_required_fields_missing(self):
        """Test validation when required fields are missing."""
        validator = FieldValidator()
        
        extracted_fields = {
            'invoice_number': {'value': 'INV-123'}
            # date is missing
        }
        
        rules = {
            'invoice_number': {'required': True},
            'date': {'required': True}
        }
        
        output_config = {'validation': {'strict': False}}
        
        result = validator.validate(extracted_fields, rules, output_config)
        
        assert result['valid'] is False
        assert len(result['errors']) > 0
        assert any('date' in error.lower() for error in result['errors'])
    
    def test_validate_confidence_threshold(self):
        """Test validation with confidence threshold."""
        validator = FieldValidator()
        
        extracted_fields = {
            'invoice_number': {'value': 'INV-123', 'confidence': 0.5}
        }
        
        rules = {
            'invoice_number': {'required': False}
        }
        
        output_config = {
            'validation': {
                'strict': False,
                'min_confidence': 0.7
            }
        }
        
        result = validator.validate(extracted_fields, rules, output_config)
        
        assert len(result['warnings']) > 0
        assert any('confidence' in warning.lower() for warning in result['warnings'])

