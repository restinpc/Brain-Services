"""Reuse the native source selector. No explanation generator here."""
def selector(provider):
    import model
    request=provider['request']
    return {'source_name':model._source_from_index({'rates_table':provider['rates_table']},request[5])}
