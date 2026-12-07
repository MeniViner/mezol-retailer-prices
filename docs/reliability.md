# MeZol collection reliability and recovery

## Local verification

Run with Python 3.12 and Node 22 or newer. The tests inject retailer, archive, Pages and GitHub responses locally. The object-store suite includes the local S3 emulator.

```sh
python -m pip install -r requirements-audit.txt -r infra/object-storage/requirements-test.txt pytest
python -m pytest -q
node --test watchdog/watchdog.test.mjs
actionlint .github/workflows/retailers.yml
```

For a network-enabled shadow capture after approval, use a new output path and a local configuration targeting a new namespace. The national GitHub workflow offers an equivalent `shadow` mode with an ephemeral local store and an operations artifact. The standalone publisher and existing Pages shard layout remain compatible.

```sh
python reliability.py --run-id <unique-run-id> --output /tmp/mezol-candidate \
  --report /tmp/mezol-operations.json --shadow-config /path/to/local.json --apply-local-shadow
```

## Candidate and interfaces

1. Read the serving release marker and exact chain indexes. The cache supplies shard bytes after matching the index digest. Evicted or mismatched cache entries are recovered from Pages, with their original metadata. An unverified or unavailable prior publication prevents replacement.
2. Run at most six collectors in one runner with a shared parent request/byte ledger and per-source child budgets. Each affected source gets at most one orchestration retry for transient failures after a two-second delay. The transport already retries eligible failures once with exponential backoff. Auth blocks, throttling, exhausted budgets and open circuits suppress retries. A second failed attempt can restore its verified first-attempt input.
3. Verify compressed digests, decompress with bounds, match key/GLN/source filename and date, and validate counts and price rows. A rejected candidate falls back to the verified prior chain where available. A failed source without a prior chain is reported as missing. A prior verified branch cannot disappear or regress. Partial publication is valid when at least one shard is verified and the prior generation is preserved.
4. Join B's accepted `observations.json` rows using the exact chain/store key, verified XML GLN, raw SHA, filename and selected compressed SHA. A receives the final compressed digest and distinct observed/fetched timestamps. Identical carry-forward with known provenance gets `retained: true`. Legacy fetch history and unsupported metadata stay null. Prior recorded successes are compacted to latest direct, latest any and latest for the current hash. A's health, run report, coverage and identity registry retain their versioned schemas.
5. Stage `publication.json`, `operations.json`, A sidecars and the existing feed assets together. The marker binds health, operations, observations and index bytes. Recheck the public generation before releasing the local candidate. The Pages deploy job is serialized by the existing workflow group and verifies the live run ID and revision. D's local shadow publisher stores sidecars under `manifests/` and shards under `serving/`, verifies full release bytes, and uses a conditional active pointer with a valid previous release.
6. A repeated run ID or completed schedule slot returns without collection or a new release. A full morning run uses its Israel-local slot, also accepted as an explicit watchdog input. The latest 16 covered slots survive targeted retries. A daily run delayed by 24 hours or more is ambiguous without a native occurrence ID from GitHub.

C's incremental processor remains opt-in. Supply `--history-db /path/to/state.sqlite` with the local shadow configuration to export C's history read-only. D includes the partition manifest and original gzip JSONL format in the same release. PriceFull and Pages serving stay compatible. The scheduled workflow does not ingest C inputs or publish price history.

## Shared request limits

| Scope | National | Ashkelon |
| --- | ---: | ---: |
| Total collector HTTP requests per run | 8,300 | 300 |
| Over API requests per run | 360 | 60 |
| Over archive R2 host requests per run | 240 | 60 |
| Collector transferred bytes per run | 1,500,000,000 | 65,000,000 |
| Collection admission deadline | 52 min | 22 min |

One runner and concurrency group per repository make these shared limits apply across its collectors, including redirects and retries. Both repositories pace Over API and R2 admissions at 2.2 seconds per grouped host. The two repositories use fixed aggregate allocations for separate runners and can overlap. Circuits share state within a run. A limit is an application admission ceiling, not a provider quota or throughput claim. The national Pages restore ledger is separate (3,000 requests / 1 GB / 22 minutes to restore and four minutes for the final generation check). The 12-request PriceIL allowance is used by the Ashkelon spot check. A hosted shadow run is needed to tune throughput and coverage against the limits.

## Before changes (30 November–6 December 2026, Israel)

| Metric | National | Ashkelon |
| --- | ---: | ---: |
| Configured slots / schedule-created runs | 14 / 12 | 7 / 6 |
| Run conclusions | 12 success | 3 success, 3 failure |
| Median run duration | 6m 02.5s | 5m 38.5s |
| Median fetch or refresh job | 26s across 396 jobs | 320s across 6 jobs |
| Slowest fetch or refresh job | 714s | 379s |
| Median assembly / deploy job | 19.5s / 10.5s | 11s publish job |
| Median cache restore and chain artifact upload step | 1s / 2s | no cache step |
| Median Pages artifact upload step | 10.5s | 1.5s |

The three Ashkelon failures occurred at the former partial-coverage flag after public revision verification. For a timing estimate, assign each run to the latest nominal matching slot at or before its creation. The national `DIRECT_ONLY` values in the Shufersal fetch logs identify the cron expression. The inferred median lag was 8h 54m 29s nationally (range 1h 08m 16s to 23h 23m 49s), and 9h 04m 03.5s in Ashkelon (range 1h 42m 23s to 21h 09m 18s). This model leaves national 2 December 09:46 and 3 December 05:37, plus Ashkelon 2 December 09:17, without a matched run. The API doesn't identify the intended calendar date, so an unmatched slot is an estimate.

All 12 sampled Shufersal jobs restored a cache. At the later read, the national repository had 561 cache entries totaling 5,847,428,463 bytes, and Ashkelon had zero. The seven-day artifact endpoint returned no historical entries. Active samples on 7 December were 34 national artifacts totaling 687,562,942 bytes and one Ashkelon artifact of 834,815 bytes. The draft national workflow uses one shard cache and a small operational report, with a Pages artifact only on an admitted publish job. The legacy timing data is from GitHub, and the new timing/fault data is local. [National run sample](https://github.com/MeniViner/mezol-retailer-prices/actions/runs/47918202954) · [Ashkelon run sample](https://github.com/MeniViner/mezol-ashkelon-feed/actions/runs/47914837704) · [Ashkelon partial run](https://github.com/MeniViner/mezol-ashkelon-feed/actions/runs/46809844878)

## Recovery and activation

- **Degraded:** check `operations.json` for collector codes, retries, cache misses and shared limits, and `health.json` for stale or retained branches. Use `only` with up to six configured chain IDs for a targeted run. A manual or watchdog retry preserves all other verified chains. A subsequent full run refreshes the overall run timestamp.
- **Failed or invalid release:** leave the serving release active. Resolve the failing prior checksum or storage/transport condition. Compare the marker, health digest and indexes again. If Pages already changed and its assets are wrong, restore a previously verified Pages artifact or slot through the release owner. The local D namespace supports `rollback --expected-current` and verifies its prior release. Follow D's recovery procedure for an interrupted state owner. [Object storage runbook](object-storage.md)
- **Alerting:** the watchdog emits structured changes in issue state, checks missed local slots, stale data, collector errors and fallback ratios over 20%, and rejects inconsistent publication digests. A rotated national index probe and Ashkelon's latest pointer provide additional checks. Transient collector failures can request a selective run. A missing slot can request one whole run. An invalid release or a rate-limited source never causes an automatic retry of that source. Reservations are durable and consume the slot even if GitHub's reply is lost. The cooldown is three hours per feed. The simulated clock, fixture fetcher and fake dispatch exercise all routes without external effects.
- **Hosted checklist:** verify the new workflows on their approved bases, then collect and compare shadow output before configuring Pages and the release environment. Enable the repository's `MEZOL_PAGES_ENABLED` variable only for an approved live release. The schedule entries are commented and require release-owner activation. Verify both public markers before connecting the Worker. For the Worker use the supplied Wrangler example, one SQLite Durable Object per feed and a Cron in UTC. Start in log-only mode. Review timings, CDN propagation, limits and alert routing. If automated recovery is approved, configure separate, expiring, repository-scoped GitHub credentials with Actions write, and set `RECOVERY_ENABLED`. Confirm that the two allowlisted production workflows and their inputs are on the default branches before enabling it. [Cloudflare Cron](https://developers.cloudflare.com/workers/configuration/cron-triggers/) · [Durable Object storage](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/) · [GitHub dispatch permissions](https://docs.github.com/en/rest/actions/workflows?apiVersion=2026-03-10#create-a-workflow-dispatch-event)

The local checks cover a retailer outage, Over failures and corrupt ZIP/range responses, rate limiting, cache eviction, invalid prior and candidate shards, interrupted storage publication and rollback, missed schedules, duplicated Cron events and ambiguous dispatch replies. Real cloud timing and operating cost remain open for the shadow trial.
