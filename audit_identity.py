"""Version 1 store identity contract; no fuzzy or cross-tenant automatic merges."""
import re
from collections import defaultdict

KEY = re.compile(r'([a-z0-9_-]+:[a-z0-9_-]+)\|([0-9]+)\|([0-9]+)\Z')


def split_key(key):
    match = KEY.fullmatch(key) if isinstance(key, str) else None
    if not match:
        raise ValueError('invalid_store_key')
    return match[1], str(int(match[2])), str(int(match[3]))


def normalize_key(key):
    return '|'.join(split_key(key))


def valid_gln(value):
    # Shape only: checksum validity is separately reported, never "repaired".
    return isinstance(value, str) and re.fullmatch(r'[0-9]{13}', value) is not None


def gln_checksum(value):
    return valid_gln(value) and int(value) != 0 and sum(int(n)*(1 if i%2 == 0 else 3) for i,n in enumerate(reversed(value))) % 10 == 0


def candidate_id(key, gln):
    _, sub, number = split_key(key)
    return f'mezol:store:v1:{gln}:{sub}:{number}' if valid_gln(gln) else None


def metadata_text(value):
    """Never let two copies of the same placeholder prove a physical location."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    words = re.sub(r'[\W_]+', '', value.casefold())
    if not words or not words.strip('0') or words in {
        'unknown', 'null', 'none', 'na', 'לאידוע', 'לאידועה', 'ללאכתובת', 'ללאעירמזוהה'
    }:
        return None
    return value


def reconcile(published, directory, official, aliases):
    """Return every logical key, plus explicit collisions and candidate alias links.

    Source namespaces are preserved even when the canonical candidate collides.
    Consumers may use canonical_id only when identity_status == resolved.
    """
    registry = {}
    by_normal = defaultdict(list)
    by_candidate = defaultdict(list)
    for key in sorted(set(published) | set(directory) | set(official)):
        price = published.get(key, {})
        meta = directory.get(key, {})
        direct = official.get(key, {})
        issues = []
        try:
            source, sub, number = split_key(key)
            normalized = normalize_key(key)
        except ValueError:
            source, sub, number, normalized = None, None, None, None
            issues.append('invalid_store_key')
        glns = {x for x in (price.get('gln'), meta.get('gln'), direct.get('gln')) if isinstance(x,str) and x}
        gln = next(iter(glns)) if len(glns) == 1 else None
        if len(glns) > 1:
            issues.append('gln_conflict')
        if not valid_gln(gln):
            issues.append('unknown_or_invalid_gln')
        elif not gln_checksum(gln):
            issues.append('gln_checksum_invalid')
        if direct.get('duplicate'):
            issues.append('official_identity_collision')
        # Carrefour XML/filename remaps must be supplied as separately verified
        # identity evidence; legacy inline binding is a claim, not proof here.
        if price.get('binding'):
            issues.append('legacy_binding_requires_review')
        candidate = candidate_id(key, gln) if normalized else None
        status = 'unresolved' if issues else 'resolved'
        registry[key] = {
            'source_id': source, 'subchain_id': sub, 'store_id': number,
            'gln': gln, 'canonical_id': candidate if status == 'resolved' else None,
            'candidate_id': candidate, 'identity_status': status, 'issues': issues,
            'published': key in published, 'in_directory': key in directory,
            'in_official_stores': key in official,
            'name': metadata_text(direct.get('name') or meta.get('name')),
            'address': metadata_text(direct.get('address') or meta.get('address')),
            'city': metadata_text(direct.get('city') or meta.get('city')),
            'store_type_raw': direct.get('store_type', meta.get('store_type')),
            'physical_status': 'unknown', 'closure_status': 'unknown',
            'classification_hints': [], 'missing_metadata': [],
            'metadata_source': 'retailer_stores' if direct else 'national_directory' if meta else 'unknown',
        }
        row = registry[key]
        for field in ('name','address','city','gln'):
            if not row[field]:
                row['missing_metadata'].append(field)
        label = str(row['name'] or '').lower()
        if any(token in label for token in ('אינטרנט','אונליין','online','מקוון')):
            row['classification_hints'].append('name_suggests_online')
        if any(token in label for token in ('סגור','נסגר','closed')):
            row['classification_hints'].append('name_suggests_closed')
        if normalized:
            by_normal[normalized].append(key)
        if candidate:
            by_candidate[candidate].append(key)
    collisions = []
    for kind, groups in [('normalized_key_collision', by_normal), ('canonical_id_collision', by_candidate)]:
        for identity, keys in sorted(groups.items()):
            if len(keys) < 2:
                continue
            collisions.append({'kind': kind, 'identity': identity, 'keys': keys})
            for key in keys:
                registry[key]['identity_status'] = 'ambiguous'
                registry[key]['canonical_id'] = None
                registry[key]['issues'].append(kind)
    official_numbers = defaultdict(list)
    price_numbers = defaultdict(list)
    for table, destination in ((official, official_numbers),(published, price_numbers)):
        for key in table:
            try:
                source, _, number = split_key(key)
                destination[(source,number)].append(key)
            except ValueError:
                pass
    def text(value):
        return re.sub(r'\W+', '', (metadata_text(value) or '').casefold())
    alias_results = {}
    for key, claim in sorted(aliases.items()):
        target = claim.get('target') if isinstance(claim, dict) else None
        issue = None
        try:
            source, _, _ = split_key(key)
            target_source, _, _ = split_key(target)
            if source != target_source:
                issue = 'cross_source_alias'
        except ValueError:
            issue = 'invalid_alias_key'
        if not issue and (target not in published or target == key):
            issue = 'missing_target_or_self_alias'
        if not issue and key in published:
            issue = 'alias_shadows_published_store'
        seen, cursor = {key}, target
        while not issue and cursor in aliases:
            if cursor in seen:
                issue = 'alias_cycle'
                break
            seen.add(cursor)
            next_claim = aliases[cursor]
            cursor = next_claim.get('target') if isinstance(next_claim, dict) else None
        source_gln = registry.get(key, {}).get('gln')
        target_gln = registry.get(target, {}).get('gln')
        if not issue and source_gln and target_gln and source_gln != target_gln:
            issue = 'alias_gln_conflict'
        verified = False
        incomplete = False
        if not issue and key in official and target in registry:
            _, _, number = split_key(key)
            _, _, target_number = split_key(target)
            authoritative = official[key]
            incomplete = not text(authoritative.get('name')) or not text(authoritative.get('address'))
            verified = (number == target_number and len(official_numbers[(source,number)]) == 1
                        and len(price_numbers[(source,number)]) == 1
                        and authoritative.get('gln') == published[target].get('gln') == source_gln == target_gln
                        and source_gln is not None
                        and registry[key]['identity_status'] == 'resolved'
                        and registry[target]['identity_status'] == 'resolved'
                        and not authoritative.get('duplicate')
                        and text(claim.get('name')) == text(authoritative.get('name'))
                        and bool(text(authoritative.get('name')))
                        and text(claim.get('address')) == text(authoritative.get('address'))
                        and bool(text(authoritative.get('address'))))
        reason = ('official_unique_store_number_name_address_gln' if verified else
                  'missing_official_name_or_address' if incomplete else 'published_claim_requires_official_binding')
        alias_results[key] = {'target': target, 'status': 'rejected' if issue else 'verified' if verified else 'unverified',
                              'reason': issue or reason}
        if verified:
            # The official subchain owns the canonical ID; the published key stays
            # unchanged for compatibility. This merge has explicit evidence.
            registry[target]['canonical_id'] = registry[key]['canonical_id']
    # Address matches identify review candidates, never establish identity.
    addresses = defaultdict(list)
    for key, row in registry.items():
        if row['address'] and row['city']:
            address = re.sub(r'\W+', '', row['address'].lower())
            city = re.sub(r'\W+', '', row['city'].lower())
            if address and city:
                addresses[(row['source_id'], city, address)].append(key)
    candidates = [keys for _,keys in sorted(addresses.items()) if len(keys)>1]
    return registry, collisions, alias_results, candidates
