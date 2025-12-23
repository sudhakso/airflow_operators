"""
Validation utilities for extracted fields.
"""

import logging
from typing import Dict, Any, List

logger = logging.getLogger(__name__)


class FieldValidator:
    """Utility class for validating extracted fields."""
    
    def validate(
        self,
        extracted_fields: Dict[str, Any],
        extraction_rules: Dict[str, Any],
        output_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Validate extracted fields against rules.
        
        :param extracted_fields: Dictionary of extracted fields
        :type extracted_fields: Dict[str, Any]
        :param extraction_rules: Extraction rules configuration
        :type extraction_rules: Dict[str, Any]
        :param output_config: Output configuration
        :type output_config: Dict[str, Any]
        :return: Validation result
        :rtype: Dict[str, Any]
        """
        errors = []
        warnings = []
        
        # Check required fields
        for field_name, field_config in extraction_rules.items():
            required = field_config.get('required', False)
            if required:
                if field_name not in extracted_fields:
                    errors.append(f"Required field '{field_name}' not found")
                elif extracted_fields[field_name].get('value') is None:
                    errors.append(f"Required field '{field_name}' has no value")
        
        # Check confidence thresholds
        min_confidence = output_config.get('validation', {}).get('min_confidence')
        if min_confidence:
            for field_name, field_data in extracted_fields.items():
                if isinstance(field_data, dict):
                    confidence = field_data.get('confidence')
                    if confidence and confidence < min_confidence:
                        warnings.append(
                            f"Field '{field_name}' has low confidence: {confidence} < {min_confidence}"
                        )
        
        valid = len(errors) == 0
        
        result = {
            'valid': valid,
            'errors': errors,
            'warnings': warnings,
            'strict': output_config.get('validation', {}).get('strict', False)
        }
        
        if errors:
            logger.warning(f"Validation found {len(errors)} errors: {errors}")
        if warnings:
            logger.info(f"Validation found {len(warnings)} warnings: {warnings}")
        
        return result

