"""Explicit retailer field variants, without inferring sale units from products."""


def weight_declaration(chain, fields):
    """Return (boolean string, used Wolt alias); reject conflicting declarations.

    Wolt's official PriceFull uses blsWeighted (lowercase L), not bIsWeighted
    (uppercase I). The alias is retailer-scoped; absent flags stay unknown.
    """
    names = ['bisweighted', 'isweighted']
    if chain == 'wolt:wolt':
        names.append('blsweighted')
    values = [(name, fields[name].strip().lower()) for name in names if name in fields]
    if not values or all(not value for _, value in values):
        return '', False
    normalized = {'0': '0', 'false': '0', '1': '1', 'true': '1'}
    flags = {normalized.get(value, 'invalid') for _, value in values}
    if len(flags) != 1 or 'invalid' in flags:
        return 'invalid', False
    return flags.pop(), any(name == 'blsweighted' for name, _ in values)
