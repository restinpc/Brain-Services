"""Evidence identity adapter; reuses the native MQL classifier when supplied.

This module does not independently classify economic measurements. Providers
attach the exact encoded key while constructing their native feature index.
"""
from .contracts import EvidenceError


def calendar_key(row):
    key=row.get('_explanation_feature_code')
    if not key:raise EvidenceError('calendar provider must export the native encoded key')
    return key
