"""Presentation adapter. Uses native classification, never a parallel classifier."""
from mql_features import classify,weight_code


def records(dataset):
    result=[]
    for row in dataset:
        if row.get('event_id') is None or not row.get('currency_code'):continue
        key=(int(row['event_id']),str(row['currency_code']),str(row.get('importance') or 'none').lower(),
             *classify(row.get('forecast_value'),row.get('previous_value'),row.get('old_previous_value'),row.get('actual_value')))
        result.append({**row,'_explanation_feature_code':weight_code(key)})
    return result
