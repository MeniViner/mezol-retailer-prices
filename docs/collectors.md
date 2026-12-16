# Collector contract v1 — Agent B

This branch preserves the existing branch keys, `index.json` stores/aliases, gzip
shard paths, row layout and `retailer`/`archive` source labels. Nothing is deployed.

## Discovery and observations

`retailer_sources.discover(chain, client, today, max_files=None)` returns
`(iterator[(filename, download_url)], adapter_or_none)`. References come from a
configured public portal, filtered by its expected GLN and a seven-day window.
URLs may expire: consume them during the same run. Do not persist signed queries.
This is a collector interface for A/C; it does not replace their canonical schema.

`collector_contract.observation()` creates schema version 1. `observations.json`
is an additive per-chain sidecar, containing:

| Field | Meaning |
| --- | --- |
| chain, source, file, url | Configured tenant, actual supplier, original filename, URL without query/fragment |
| observedAt | Observation clock with Jerusalem offset; never a source freshness claim |
| stages | Separate listing, download, decompression, parsing and identity results |
| status | ok, failed, not_reached; plain JSON probes can use not_applicable |
| code, detail, httpStatus, blockedBy | Sanitized cause and the stage that prevented later work |
| rawSha256, downloadedBytes | Original input fingerprint and measured size |
| xmlIdentity | Verified retailer/subchain/store identifiers, before canonical mapping |
| publication / decision | Eligibility or rejection independently of successful XML/identity checks |
| requestsByDomain, transferredBytes | Process-local request and response-byte accounting |

Shard manifest entries add `observationVersion`, `rawSha256`, `sourceEffectiveAt`,
`observedAt`, `identityStatus`, `sourceUrl`. Existing `stamp` remains compatible.
Carrefour alternative numbering retains its official directory proof. KT
`5144744100002` and Bina Meshnat Yosef `7290058289400` are distinct tenants.
Identity-valid XML can still contain no usable prices. Wolt venues are not partner
supermarket inventory. None of these observations prove stock availability.

The discovery/window interfaces here cover PriceFull. Stores remain available via
the returned adapter; Price/Promo/PromoFull normalization belongs to C. Integration
with A's final identity contract is still required before combining branches.

## Fallback order and safety

1. Direct public retailer portal, including the KT wrapper and validated Cerberus
   text/plain JSON compatibility. Direct Carrefour runs before Over in both repos.
2. Over archive recovery for missing/stale branches. Only the documented R2 host
   is accepted. ZIP central directory and selected members use HTTP ranges and a
   strong ETag/If-Match. An ignored range or changed archive stops recovery; there
   is no full-archive download fallback. At most two prior version days are sought.
3. Checksum-verified last-known-good shards. Original freshness is retained. A
   newer local cached shard wins over an older serving manifest. With no usable
   baseline and no valid replacement, no usable coverage is invented.

In the Ashkelon national emergency basket, Over and PriceIL have independent
failure boundaries. PriceIL is a fixed public three-product spot check, with at
most eight individual store resolutions and twelve total requests per run.
Mapping requires GLN + official store number + unique nonempty normalized address.
Only explicit non-weighted products and recent valid dates are admitted. Existing
quote tuples remain `[cents, day, supplier]`. Since that legacy contract has only
day precision, equal-day quotes are retained even across suppliers; intraday
updates need C's precise timestamp contract. Old quotes keep their old dates.

Full files use exact filename timestamps first, then source priority for ties.
Equal-time/equal-source conflicting payloads do not silently replace existing
data. Wrong GLN/subchain/store, unknown weight semantics, corrupt archives and
empty files cannot overwrite a valid shard. XML DTDs/entities, ambiguous ZIPs,
unsafe member paths and oversized expansion are rejected.

Open Israeli Supermarkets is evaluated but not enabled: its two code repositories
have non-commercial licenses requiring written permission for commercial use;
no code was copied. No API key was provisioned and API redistribution permission
was not established. No alternative endpoint or proxy is guessed.

## Budgets and operating limits

`SafeClient` is a standard-library HTTP transport compatible with the adapter's
small client API. It validates TLS using certifi when installed, otherwise the
system trust store. HTTPS allowlists, public DNS addresses and redirect checks
apply at each hop; login POSTs cannot redirect to another host. Cookies remain in
the client session. 401/403/429 open a per-domain circuit for the rest of the run.
Only transport/5xx failures receive one retry. Rate denial never triggers retries.

Default full-chain limits: 1,200 requests, 600 per domain, 500 MB transferred,
20 MB per response, 90 MB expanded XML, 1.1 seconds between requests to the same
domain. PriceIL uses at least 3.2 seconds and a 12-request allowance. Redirects,
failed requests and retries count. Archive range chunks are at most 8 MB; outer
archive size is capped at 2 GB, without downloading it in full.

The 33-source diagnostic is capped at 180 requests / 80 per domain / 60 MB and
one price file per source. Requests use the current permitted host; no proxies,
VPNs, CAPTCHA handling, account creation or infrastructure were introduced.

**Budgets coordinate clients in one Python process, not separate Actions jobs.**
E must coordinate shared-domain jobs before production rollout; existing workflows
were deliberately left untouched. A successful local permitted-network sample does
not prove GitHub-hosted accessibility or resolve geographic restrictions.

Shared `collector_http.py`, `collector_payload.py`, `collector_archive.py` and
`collector_contract.py` are identical standalone copies in the two repositories
so each PR is independently testable. Keep them synchronized until a versioned
shared package is adopted. No account or paid service is required.

## Reproduce

Use Python 3.12, `pip install -r requirements.txt pytest`, then:

```sh
python -m pytest -q
python diagnose_collectors.py --fixed --output /tmp/mezol-collector-check/retailers.json
python diagnose_fallbacks.py --output /tmp/mezol-collector-check/fallbacks.json
```

For an individual source add `--chain laib:hcohen`. Live scripts are manual and
write only diagnostics. Do not treat the historical `before.json` as a new probe:
it records the initial 0.2.0 run and its CA-bundle limitation. `--fixed` is the
supported diagnostic path for this branch.

`python refresh.py kt:kt --direct-only --max-requests 12` exercises the existing
local publication path without deploying. The run recorded in the evidence had
no previous KT baseline and correctly produced zero usable branches. Seeded
regression tests separately verify retention, source ordering and cache rollback.

See [the current evidence report](collector-evidence/README.md) for measured
results, licensing sources and remaining blockers.
