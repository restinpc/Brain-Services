"""Opt-in EML configuration, independent of legacy Framework ML."""

def eml_enabled(config):
    """Use a genuine TOML boolean, not truthiness of strings."""
    eml=config.get('eml', {})
    ml=config.get('ml', {})
    if not isinstance(eml, dict) or not isinstance(ml, dict):
        raise ValueError('EML_CONFIG: [eml] and [ml] must be TOML tables')
    active=eml.get('enabled', False)
    legacy=ml.get('enabled', False)
    if type(active) is not bool or type(legacy) is not bool:
        raise ValueError('EML_CONFIG: enabled must be a TOML boolean (true/false)')
    if active and legacy:
        raise ValueError('EML_CONFIG: [eml] and [ml] cannot both be enabled')
    return active
