"""Join Carrefour's two branch numbering schemes against its official Stores file."""
from collections import Counter
import re
from israeli_prices import parse

def store_bindings(data):
    listing = parse(data)
    if listing.chain_id != "7290055700007":
        raise ValueError("Wrong retailer directory")
    active_ids = {int(s.store_id) for s in listing.stores if (s.store_id or "").isdigit()}
    candidates = {}
    counts = Counter()
    for s in listing.stores:
        # The four-digit outlet code appears in the official display name.
        m = re.search(r"\((\d{3})\d\)\s*$", s.name or "")
        if not m or not (s.sub_chain_id or "").isdigit() or not (s.store_id or "").isdigit(): continue
        legacy = int(m[1])
        counts[legacy] += 1
        candidates[(int(s.sub_chain_id),int(s.store_id))] = {
            "xmlStore":legacy,"name":s.name.strip(),"address":(s.address or "").strip()}
    # If a second physical store also owns that number, leave the join unresolved.
    return {k:v for k,v in candidates.items() if counts[v["xmlStore"]]==1 and v["xmlStore"] not in active_ids}
