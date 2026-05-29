"""Validation functions for normalized CDC messages."""
import logging
from collections import defaultdict
from typing import Any, Dict, List, Optional, Set, Tuple

logger = logging.getLogger(__name__)


class CDCMessageValidator:
    VALID_OPERATIONS = {'c', 'r', 'u', 'd', 'create', 'insert', 'read', 'update', 'delete'}
    REQUIRED_FIELDS = ['op', 'source']
    REQUIRED_SOURCE_FIELDS = ['version', 'connector', 'name', 'ts_ms']
    
    def __init__(self) -> None:
        self.seen_keys: Set[str] = set()
        self.duplicate_count = 0
        self.missing_data_count = 0
        self.invalid_op_count = 0
    
    def validate_message_structure(self, message: Dict) -> Tuple[bool, str]:
        if not isinstance(message, dict):
            return False, "Message is not a dictionary"
        
        for field in self.REQUIRED_FIELDS:
            if field not in message:
                return False, f"Missing required field: {field}"
        
        source = message.get('source', {})
        if not isinstance(source, dict):
            return False, "Source is not a dictionary"
        
        for field in self.REQUIRED_SOURCE_FIELDS:
            if field not in source:
                return False, f"Missing required source field: {field}"
        
        return True, ""
    
    def validate_operation(self, op: str) -> Tuple[bool, str]:
        if op not in self.VALID_OPERATIONS:
            self.invalid_op_count += 1
            return False, f"Invalid operation: {op}"
        return True, ""

    @staticmethod
    def _message_timestamp(message: Dict[str, Any]) -> Optional[Any]:
        if message.get('timestamp') is not None:
            return message['timestamp']
        if message.get('ts_ms') is not None:
            return message['ts_ms']
        source = message.get('source', {})
        if isinstance(source, dict):
            return source.get('ts_ms')
        return None
    
    def check_duplicate(self, message: Dict) -> bool:
        source = message.get('source', {})
        table = source.get('table', '')
        timestamp = self._message_timestamp(message)
        key = f"{table}:{timestamp}"
        
        if key in self.seen_keys:
            self.duplicate_count += 1
            logger.warning("Duplicate detected: %s", key)
            return True
        
        self.seen_keys.add(key)
        return False
    
    def check_missing_data(self, message: Dict) -> Tuple[bool, List[str]]:
        errors = []
        op = message.get('op', '')
        
        if op in ('u', 'update'):
            if 'before' not in message or not message.get('before'):
                errors.append("Missing 'before' data for UPDATE")
            if 'after' not in message or not message.get('after'):
                errors.append("Missing 'after' data for UPDATE")
        
        elif op in ('c', 'create', 'insert', 'r', 'read'):
            if 'after' not in message or not message.get('after'):
                errors.append("Missing 'after' data for INSERT/READ")
        
        elif op in ('d', 'delete'):
            if 'before' not in message or not message.get('before'):
                errors.append("Missing 'before' data for DELETE")
        
        if errors:
            self.missing_data_count += 1
        
        return len(errors) == 0, errors
    
    def group_by_operation(self, messages: List[Dict]) -> Dict[str, List[Dict]]:
        grouped = defaultdict(list)
        for msg in messages:
            op = msg.get('op', 'unknown')
            grouped[op].append(msg)
        return dict(grouped)
    
    def validate_batch(self, messages: List[Dict]) -> Dict:
        results = {
            'total': len(messages),
            'valid': 0,
            'invalid': 0,
            'duplicates': 0,
            'missing_data': 0,
            'invalid_ops': 0,
            'by_operation': {},
            'errors': []
        }
        
        for msg in messages:
            is_valid, error = self.validate_message_structure(msg)
            if not is_valid:
                results['invalid'] += 1
                results['errors'].append(error)
                continue
            
            op = msg.get('op', '')
            is_valid, _ = self.validate_operation(op)
            if not is_valid:
                results['invalid_ops'] += 1
                results['invalid'] += 1
                results['errors'].append(f"Invalid op: {op}")
                continue
            
            if self.check_duplicate(msg):
                results['duplicates'] += 1
            
            has_missing, missing_errors = self.check_missing_data(msg)
            if not has_missing:
                results['missing_data'] += len(missing_errors)
                results['errors'].extend(missing_errors)
            
            results['by_operation'][op] = results['by_operation'].get(op, 0) + 1
            results['valid'] += 1
        
        return results
    
    def get_stats(self) -> Dict:
        return {
            'total_duplicates': self.duplicate_count,
            'total_missing_data': self.missing_data_count,
            'total_invalid_ops': self.invalid_op_count
        }
    
    def reset(self) -> None:
        self.seen_keys.clear()
        self.duplicate_count = 0
        self.missing_data_count = 0
        self.invalid_op_count = 0


