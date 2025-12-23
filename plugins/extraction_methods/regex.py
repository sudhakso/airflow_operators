"""
Regex-based extraction method.
"""

import re
import logging
from typing import Dict, Any, List, Optional

from airflow_operators.plugins.extraction_methods.base import BaseExtractionMethod

logger = logging.getLogger(__name__)


class RegexExtractionMethod(BaseExtractionMethod):
    """
    Regex-based field extraction.
    
    Supports pattern matching with configurable flags.
    """
    
    def extract(self, text: str, field_name: str, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract field using regex pattern.
        
        Expected config:
        - pattern: Regex pattern string
        - flags: List of flag names (e.g., ['IGNORECASE', 'MULTILINE'])
        - group: Capture group number (default: 1)
        - all_matches: Return all matches or just first (default: False)
        
        :param text: Input text
        :type text: str
        :param field_name: Field name
        :type field_name: str
        :param config: Extraction configuration
        :type config: Dict[str, Any]
        :return: Extracted value with metadata
        :rtype: Dict[str, Any]
        """
        pattern = config.get('pattern')
        if not pattern:
            raise ValueError(f"Pattern required for regex extraction of field: {field_name}")
        
        # Build regex flags
        flags = 0
        flag_names = config.get('flags', [])
        flag_map = {
            'IGNORECASE': re.IGNORECASE,
            'MULTILINE': re.MULTILINE,
            'DOTALL': re.DOTALL,
            'VERBOSE': re.VERBOSE
        }
        for flag_name in flag_names:
            flags |= flag_map.get(flag_name.upper(), 0)
        
        # Compile pattern
        regex = re.compile(pattern, flags)
        
        # Extract matches
        group = config.get('group', 1)
        all_matches = config.get('all_matches', False)
        
        if all_matches:
            matches = regex.findall(text)
            if matches:
                # If using groups, extract the specified group
                if isinstance(matches[0], tuple):
                    values = [match[group - 1] if len(match) >= group else match[0] for match in matches]
                else:
                    values = matches
                value = values if len(values) > 1 else values[0]
            else:
                value = None
        else:
            match = regex.search(text)
            if match:
                if match.groups():
                    value = match.group(group)
                else:
                    value = match.group(0)
            else:
                value = None
        
        result = {
            'value': value,
            'field_name': field_name,
            'method': 'regex',
            'pattern': pattern,
            'found': value is not None
        }
        
        if value is None:
            logger.warning(f"No match found for field {field_name} with pattern: {pattern}")
        else:
            logger.info(f"Extracted {field_name}: {value}")
        
        return result

