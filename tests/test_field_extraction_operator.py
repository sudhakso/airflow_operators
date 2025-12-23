"""
Unit tests for Field Extraction Operator.
"""

import pytest
import tempfile
import yaml
from unittest.mock import Mock, patch, mock_open

from airflow_operators.operators.field_extraction_operator import FieldExtractionOperator
from airflow_operators.plugins.extraction_methods.regex import RegexExtractionMethod


class TestFieldExtractionOperator:
    """Test cases for FieldExtractionOperator."""
    
    @pytest.fixture
    def sample_rules(self):
        """Sample extraction rules."""
        return {
            'extraction_rules': {
                'invoice_number': {
                    'type': 'regex',
                    'pattern': 'INV-\d+',
                    'required': True
                },
                'date': {
                    'type': 'regex',
                    'pattern': '\d{4}-\d{2}-\d{2}',
                    'required': True
                },
                'total': {
                    'type': 'regex',
                    'pattern': '\$\d+\.\d{2}',
                    'required': False
                }
            },
            'output': {
                'format': 'json',
                'include_confidence': True,
                'validation': {
                    'strict': False
                }
            }
        }
    
    @pytest.fixture
    def sample_text(self):
        """Sample text for extraction."""
        return """
        Invoice Number: INV-12345
        Date: 2024-01-15
        Total: $1,234.56
        """
    
    @pytest.fixture
    def mock_context(self):
        """Create a mock Airflow context."""
        context = {
            'ti': Mock(),
            'dag': Mock(),
            'task': Mock(),
        }
        context['ti'].xcom_pull = Mock(return_value=None)
        context['ti'].xcom_push = Mock()
        return context
    
    def test_field_extraction_operator_initialization(self):
        """Test field extraction operator initialization."""
        op = FieldExtractionOperator(
            task_id='test_extract',
            input_text='sample text',
            extraction_rules={'extraction_rules': {}}
        )
        assert op.task_id == 'test_extract'
        assert op.input_text == 'sample text'
    
    def test_load_rules_from_dict(self, sample_rules):
        """Test loading rules from dictionary."""
        op = FieldExtractionOperator(
            task_id='test',
            input_text='text',
            extraction_rules=sample_rules
        )
        rules = op._load_rules()
        assert 'extraction_rules' in rules
        assert 'invoice_number' in rules['extraction_rules']
    
    def test_load_rules_from_yaml_file(self, sample_rules, tmp_path):
        """Test loading rules from YAML file."""
        rules_file = tmp_path / 'rules.yaml'
        with open(rules_file, 'w') as f:
            yaml.dump(sample_rules, f)
        
        op = FieldExtractionOperator(
            task_id='test',
            input_text='text',
            extraction_rules=str(rules_file)
        )
        rules = op._load_rules()
        assert 'extraction_rules' in rules
    
    def test_get_text_from_input_string(self, mock_context):
        """Test getting text from string input."""
        op = FieldExtractionOperator(
            task_id='test',
            input_text='simple text',
            extraction_rules={'extraction_rules': {}}
        )
        text = op._get_text_from_input(mock_context)
        assert text == 'simple text'
    
    def test_get_text_from_input_dict(self, mock_context):
        """Test getting text from dict input."""
        op = FieldExtractionOperator(
            task_id='test',
            input_text={'text': 'dict text'},
            extraction_rules={'extraction_rules': {}}
        )
        text = op._get_text_from_input(mock_context)
        assert text == 'dict text'
    
    @patch('airflow_operators.operators.field_extraction_operator.RegexExtractionMethod')
    def test_execute_extraction(self, mock_regex_method, sample_rules, sample_text, mock_context):
        """Test field extraction execution."""
        # Setup mock
        mock_method = Mock()
        mock_method.extract.side_effect = [
            {'value': 'INV-12345', 'found': True},
            {'value': '2024-01-15', 'found': True},
            {'value': '$1,234.56', 'found': True}
        ]
        mock_regex_method.return_value = mock_method
        
        op = FieldExtractionOperator(
            task_id='test',
            input_text=sample_text,
            extraction_rules=sample_rules,
            extraction_method='regex'
        )
        
        result = op.execute(mock_context)
        
        assert 'fields' in result
        assert 'invoice_number' in result['fields']
        assert result['fields']['invoice_number']['value'] == 'INV-12345'
    
    def test_execute_with_missing_required_field(self, sample_rules, mock_context):
        """Test execution when required field is missing."""
        sample_rules['extraction_rules']['invoice_number']['pattern'] = 'NONEXISTENT-\d+'
        
        op = FieldExtractionOperator(
            task_id='test',
            input_text='No matching text here',
            extraction_rules=sample_rules,
            extraction_method='regex'
        )
        
        # Should not raise error if strict validation is False
        result = op.execute(mock_context)
        assert 'fields' in result


class TestRegexExtractionMethod:
    """Test cases for Regex extraction method."""
    
    def test_regex_extraction_simple(self):
        """Test simple regex extraction."""
        method = RegexExtractionMethod()
        text = "Invoice Number: INV-12345"
        config = {
            'pattern': 'INV-\d+',
            'required': False
        }
        
        result = method.extract(text, 'invoice_number', config)
        
        assert result['value'] == 'INV-12345'
        assert result['found'] is True
    
    def test_regex_extraction_with_group(self):
        """Test regex extraction with capture group."""
        method = RegexExtractionMethod()
        text = "Date: 2024-01-15"
        config = {
            'pattern': 'Date:\s*(\d{4}-\d{2}-\d{2})',
            'group': 1,
            'required': False
        }
        
        result = method.extract(text, 'date', config)
        
        assert result['value'] == '2024-01-15'
    
    def test_regex_extraction_not_found(self):
        """Test regex extraction when pattern not found."""
        method = RegexExtractionMethod()
        text = "No match here"
        config = {
            'pattern': 'INV-\d+',
            'required': False
        }
        
        result = method.extract(text, 'invoice_number', config)
        
        assert result['value'] is None
        assert result['found'] is False
    
    def test_regex_extraction_with_flags(self):
        """Test regex extraction with flags."""
        method = RegexExtractionMethod()
        text = "invoice number: inv-12345"
        config = {
            'pattern': 'INV-\d+',
            'flags': ['IGNORECASE'],
            'required': False
        }
        
        result = method.extract(text, 'invoice_number', config)
        
        assert result['value'] == 'inv-12345'
    
    def test_regex_extraction_all_matches(self):
        """Test regex extraction with all matches."""
        method = RegexExtractionMethod()
        text = "INV-123 INV-456 INV-789"
        config = {
            'pattern': 'INV-\d+',
            'all_matches': True,
            'required': False
        }
        
        result = method.extract(text, 'invoice_numbers', config)
        
        assert isinstance(result['value'], list)
        assert len(result['value']) == 3

