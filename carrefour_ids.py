"""Join Carrefour's two branch numbering schemes against its official Stores file."""
from collections import Counter
import gzip
import re
from israeli_prices import parse
from collector_payload import unpack
from collector_archive import read_member

def store_bindings(data):
    listing = parse(unpack(data))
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
    return {k:{**v, **({"collision":True} if v["xmlStore"] in active_ids else {})}
            for k,v in candidates.items() if counts[v["xmlStore"]]==1}

def paired_bindings(bindings, latest, archive):
    """Resolve a reused number only when the other outlet has its own
    independently identified legacy number in the same day's official files."""
    result={k:v for k,v in bindings.items() if not v.get("collision")}
    for (sub,number),proof in bindings.items():
        if not proof.get("collision"): continue
        other = proof["xmlStore"]
        peer = bindings.get((sub,other))
        left=latest.get(("7290055700007",sub,number))
        right=latest.get(("7290055700007",sub,other))
        if not peer or peer["xmlStore"]==other or not left or not right or left[0].date()!=right[0].date(): continue
        try:
            header=unpack(read_member(archive, right[1]))[:2048].decode("utf-8-sig",errors="strict")
            fields={k:int(v) for k,v in re.findall(r"<(ChainID|SubChainID|StoreID)>\s*(\d+)\s*</",header,re.I)}
            fields={k.lower():v for k,v in fields.items()}
            if fields=={"chainid":7290055700007,"subchainid":sub,"storeid":peer["xmlStore"]}:
                result[(sub,number)]={k:v for k,v in proof.items() if k!="collision"}
        except (OSError,ValueError): continue
    return result
