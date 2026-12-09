# Workstream A contracts, version 1.0.0

This is an opt-in sidecar audit, owned by A. `refresh.py`, `publish.py`,
`chains.json`, `national_feed.py`, production dependencies and workflows are unchanged.
The ashkelon-feed repository is consumed through its national directory, not patched.
The schemas in `schemas/v1/` use JSON Schema 2020-12. Any breaking field or identity
change requires a new major schema/identity version. Examples and tests are synthetic.

## Run and reproduce

From the retailer-prices checkout, using Python 3.10+:

```sh
python3 -m venv /tmp/mezol-audit-venv
/tmp/mezol-audit-venv/bin/pip install -r requirements-audit.txt
/tmp/mezol-audit-venv/bin/python -m unittest discover -s tests -v
/tmp/mezol-audit-venv/bin/python audit_collect.py --output /tmp/mezol-snapshot --official
python3 audit.py --snapshot /tmp/mezol-snapshot --output /tmp/mezol-report \
  --as-of 2026-12-07T21:30:00Z --fresh-hours 24 --stale-hours 48
```

Choose an actual audit time for a new snapshot; the example demonstrates a pinned
clock, not a claim that a later snapshot existed at that time. A snapshot destination
must be empty. `snapshot.json` records the retrieval time, exact-byte SHA-256 and size
of each input; `audit.py` refuses digest mismatches and duplicate JSON keys. Retain
working inputs outside the evidence deliverables when exact offline replay is needed.
No network access occurs in the default audit. The core audit needs only the standard
library; official inventory collection needs the pinned existing library and lxml.
Supplying `--observations` also enables JSON Schema validation via jsonschema.

Add `--verify-shards local` for a local published site or `--verify-shards remote`
for all manifest shards on the known GitHub Pages origin. Verification checks compressed
SHA-256, bounded decompression, key/GLN/filename/timestamp equality, exact row count,
positive integer cents and duplicate product keys. It does not certify inventory,
retailer billing accuracy or every product/unit semantic. Default index-only mode is
`indexed_unverified`, never `verified`. Malformed/missing indexes stay explicit.
Exit 0 means the audit completed (including degraded results), 2 means no published
store could be reported, other errors fail the invocation. Automation must inspect
`health.status`, not just exit status.

The collector downloads 33 configured source indexes plus any additional source
names discovered in the directory; there is no public global index listing arbitrary
unconfigured folders. An undeclared folder absent from both is not discoverable here.
The direct inventory probe uses at most 8 requests / source, 8-second network timeouts,
35-second subprocess deadline, 8 MB response/decompression bounds, no retry, at least
250 ms between requests, four unrelated domains at a time and serial Cerberus tenants.
It allows only same-host HTTPS redirects and uses the public adapter login where
required. It does not bypass blocks, quotas or authentication. City Market uses its
existing specialized parser. KT and Netiv Hesed lack a verified Stores integration;
this is an explicit unsupported probe result, not evidence that the retailer is down.

Network results can race a publication: an old index and a new shard must produce a
digest mismatch. Refresh the snapshot explicitly. Never accept mismatching bytes or
rewrite their hash. `--reuse-verified REPORT --reuse-snapshot SNAPSHOT` alongside shard
verification reuses only an earlier verified shard with an identical complete manifest
entry. All other shards are fetched again. Per-result `method=reused_verified_digest`
and `bytes=0` mean no bytes transferred in this run, not an empty object. Local prior
reports are trusted audit artifacts, not arbitrary retailer input. Their hashes are
recorded. They do not establish any collector-success timestamp.

`--verification-report PATH/run-report.json` replays saved per-shard verification
results without the network only when the entire set of index input hashes matches.
This allows improved directory reconciliation without downloading prices again.
`measurement.verification_mode=replay` identifies that case. Compressed byte totals
in replay describe the referenced verification run, not new network traffic. Timing
metrics are intentionally not deterministic; the pure audit outputs are deterministic
for fixed inputs and clock. Reports include every published key and reproducible lists
for directory differences. Inputs are working data; handoff evidence is only the small
report set, with no shards, XML archives, dependencies or raw request logs.

## Store identity for C and F

Legacy access keys remain `source_id|subchain_id|store_id`. A source ID is a portal
namespace, **not** a legal retailer. Numeric components normalize leading zeros while
retaining the original key. A candidate canonical ID is
`mezol:store:v1:<GLN>:<subchain>:<store>`. GLN shape and checksum are checked, but a
checksum alone never proves legal ownership or a unique physical location.

Use `canonical_id` only with `identity_status=resolved`. Conflicting GLNs, duplicate
normalized keys, duplicate official tuples, invalid GLNs and unverified Carrefour
legacy XML-number bindings yield null or ambiguous identity. Cross-tenant candidate
collisions are quarantined. Address/name similarity only produces a review candidate;
it never merges branches. A canonical ID is an identity in the retailer's namespace,
not a permanent building ID; store renumbering or reuse needs new dated evidence.

An alias is verified only when the current official Stores inventory and published
prices have one unique store number each within that source, matching GLN, exact
normalized nonempty name/address, an explicit published alias, resolved identities,
and equal store numbers. The official subchain then owns the canonical ID, and both
legacy keys point to it. All other alias claims remain unverified/rejected and cannot
increase verified coverage. Subchain aliases therefore do not become extra stores.
Carrefour alternative filename/XML store numbers are **not** resolved by these rules;
C/F must quarantine them until B supplies the verified binding evidence.

`physical_status` and `closure_status` currently stay `unknown`; raw store types and
name hints are exposed separately. An official Stores entry is not proof that a store
is still open. `name_suggests_online` and `name_suggests_closed` are review hints only.
F must not recommend these as verified walk-in stores. `missing_metadata` explicitly
lists unknown name/address/city/GLN, and coverage aggregates missing fields.

## Observations required from B

B may emit a separate document conforming to `observations.schema.json`:

- `schema_version=1.0.0`, `events` and optional `source_events` arrays.
- Each store event includes the exact legacy key, GLN, provider, run ID, stage,
  outcome, source timestamp, observation/fetch timestamps, compressed shard SHA,
  retained flag, separate download/parse/identity success booleans and a sanitized
  error code. All timestamps need explicit offsets; use null when unknown.
- Emit source events even when listing failed before any branch was found. They
  include stage/outcome, request and byte counts, timestamp and sanitized error code.
  They are retained in run-report as supplied diagnostic observations, not promoted
  to store-level success.
- `success` means bytes were downloaded, parsed and matched to a store. All three
  booleans and a fetched timestamp are necessary. A listing success or HTTP 304 alone
  cannot establish a new successful fetch. Use `unchanged` for conditional retrieval.
- Retention is an explicit publication decision. `retained=true` means the current
  run carried the previous published data forward. A hash match alone does not prove
  retention; an identical file might have been fetched again. Failed observations
  must reference the retained current shard's hash to establish its retained flag.
- Include known historical successful observations, including a prior direct fetch,
  if last-success history should survive a current archive/fallback run. Success for
  a different GLN is rejected. Success for an earlier hash may establish historical
  last-success but cannot establish `fetched_at` for the current shard.

Timestamp meanings:

| Field | Meaning |
| --- | --- |
| source_timestamp | Retailer file's effective timestamp; legacy unzoned `stamp` is explicitly interpreted as Asia/Jerusalem; ambiguous DST timestamps remain unknown |
| observed_at | Audit observation clock, not a successful collector fetch |
| fetched_at | Latest explicitly verified fetch of the current hash |
| last_direct_success_at | Latest explicit successful retailer observation for this store and GLN |
| last_any_success_at | Latest explicit successful permitted-provider observation for this store and GLN |
| manifest_checked_at | Original legacy checkedAt claim, retained only for diagnosis |
| retained | true/false from a valid matching observation; null when not documented |

No historical success is synthesized from checkedAt, file date, an Actions success,
a directory refresh or the time the auditor downloaded a public shard. The retained
state remains unknown for all legacy stores without observations. Provenance reflects
the manifest's claim (`retailer`, `archive`, `over`, `priceil`, `unknown`) and is independent
of availability/freshness. It is not reclassified just because a file was downloaded
from GitHub Pages. Fresh <=24h; aging >24h to 48h inclusive; stale >48h. A source time
more than 15 minutes in the future is separately flagged. Both thresholds are configurable.

## Coverage and official denominator

`coverage.json` reports configured portal sources, raw published shard entries, unique
published keys, directory keys, direct official inventory tuples and official legal
retailer entities separately. It publishes full member lists for unmatched entries,
verified aliases, unverified alias candidates and official-only keys. The official
food roster contains 28 numbered entities, with deliberately candidate-only mappings
and an explicit missing Nitzat Haduvdevan source. Pharmacy sources are outside that
roster; they are not silently counted as missing food retailers. Parent/brand mappings
(KT, City Market, Paz/Freshmarket) need legal identifiers before they become verified.
No percentage of unique physical stores is asserted; its denominator is null.

The pinned roster was transcribed from the complete indexed government page for the
2026-07-23 amendment of the 2025 list. Direct HTTP access returned 403. Its URL, date,
retrieval caveat, scope and mapping policy are part of the versioned input. Shortened
legal labels preserve numbered membership; connected corporations in parentheses are
not counted as additional roster entries. See the source URL in the roster file.

## Integration boundaries

B owns collection and can adopt these observation hooks without changing existing
published indexes. C consumes the identity registry and preserves raw source IDs,
GLNs and original store keys alongside the resolved ID; unresolved stores are not
silently combined. F consumes health dimensions and excludes unavailable/unresolved
prices as appropriate. D can include these sidecar JSONs in an atomic publication;
A does not claim current separate GitHub Pages URLs form an atomic release. E owns
workflow wiring after review. No production workflow, deployment, billing or cloud
resource is activated by this change.
