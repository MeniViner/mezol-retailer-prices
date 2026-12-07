# MeZol shadow object storage

This runs alongside the existing GitHub Pages publication. It requires Python 3.12 or newer. Local plans use the standard library. The optional S3 adapter uses a separate dependency file. The shadow namespace treats input as opaque bytes and preserves the exact Pages index and gzip shards.

## Run locally

From the repository root, use a scratch directory for the public source snapshot. The first pilot command is a dry run. The second writes to the local shadow store under the runtime directory named in the config.

```sh
mezol_shadow_sample=$(mktemp -d)
python -m object_storage capture-city-market "$mezol_shadow_sample/bina-citymarketkiryatgat"
python -m object_storage --config infra/object-storage/local.example.json pilot \
  "$mezol_shadow_sample/bina-citymarketkiryatgat" --chain bina:citymarketkiryatgat
python -m object_storage --config infra/object-storage/local.example.json pilot \
  "$mezol_shadow_sample/bina-citymarketkiryatgat" --chain bina:citymarketkiryatgat --apply
python -m object_storage --config infra/object-storage/local.example.json status
python -m object_storage --config infra/object-storage/local.example.json gc
```

For an existing build, give `pilot` the one-chain folder from its `site/` tree. The public capture command allows up to 60 shards, 2 MB per shard and 20 MB total. It requests only City Market's fixed GitHub Pages paths and matches every shard to the captured index digest. Capture into a fresh path each time. Use `publish <folder>` for general inputs and `--expected-current RELEASE_ID` to reject an outdated publisher's view.

### Run the contract tests

```sh
uv run --python 3.12 --with-requirements infra/object-storage/requirements-test.txt \
  python -m unittest discover -s tests -v
```

Moto listens on a random loopback port and exercises the S3 adapter over HTTP. A standard library-only run skips the S3 tests. The contract suite checks concurrent writers, GC racing with publication, checksum corruption, conditional retry, previous-release validation, abrupt local process exit, failed staging, lost commit replies, budget denial and emergency stop.

## Release contract v1

Physical keys share `mezol/v1/namespaces/<namespace>/`.

| Key | Contract |
| --- | --- |
| `state.json` | JSON with `schema: 1`, `current`, `previous`, `retired`, `owner` and `revision`. The first two are release IDs or null. `retired` maps other release IDs to Unix seconds since they stopped being current or previous. `owner` is null or the mutation ID. `revision` changes on every write. |
| `releases/sha256/<release-id>.json` | Immutable UTF-8 JSON with `schema: 1` and `objects`, a mapping from logical relative path to `{"sha256":"…","size":123}`. The release ID is the SHA-256 of the exact serialized manifest bytes. |
| `blobs/sha256/<first-two>/<sha256>` | Immutable payload. SHA-256 and size describe the exact stored bytes, including compression when applicable. Identical bytes share one blob within a namespace. |

Producers can pass paths or bytes to `Repository.publish(files, apply=True)`. The first path component must be `raw`, `normalized`, `serving`, `manifests` or `history`. Use `manifests/` for source, health or coverage documents. Keep audit timestamps and provenance in the upstream payloads. Define the history partition names and serving pack formats in their respective workstreams. The publication manifest supplies identity, location and integrity for those payloads. Individual payloads are limited to 64 MB, release manifests to 8 MB and mutable state to 1 MB.

Serving code opens a snapshot with `Repository.open_release()`, then calls `read_entry(snapshot, logical_path)` for each needed object. Each operation verifies the relevant digest. Reuse the snapshot for a bounded request and reopen it after any cache period shorter than retention. For City Market the paths are `serving/bina-citymarketkiryatgat/index.json` and `serving/bina-citymarketkiryatgat/<subchain>-<store>.gz`. Each release is a complete inventory for its namespace. Include retained inputs explicitly in each published inventory that should keep them.

Publication uses strong object reads and lists. A conditional write takes ownership of `state.json` with the original current and previous IDs intact. After verified objects and the immutable release manifest are stored, a second conditional write changes both release IDs together. An exact repeat verifies the installed manifest and blobs with zero PUTs. Local storage uses a POSIX lock for compare-and-swap and atomic file replacement. On S3, the adapter requires conditional `PutObject` and uses its strong ETag for CAS. Uploads explicitly request Standard storage and include a transport checksum. SHA-256 read-back verifies the stored bytes. R2 documents a same-key concurrent write rate limit, so competing jobs also need to treat a 429 as a stop-and-inspect event. [R2 consistency model](https://developers.cloudflare.com/r2/reference/consistency/) · [Conditional S3 operations](https://developers.cloudflare.com/r2/api/s3/conditional-operations/) · [R2 limits](https://developers.cloudflare.com/r2/platform/limits/)

### Rollback, GC and interrupted mutations

- Check `status`, then use `rollback --expected-current RELEASE_ID` with the observed active ID. Run `verify` and `verify --previous` afterwards when both slots exist. Rollback verifies the target and can swap two valid releases. If current bytes are already damaged, it promotes the valid previous release and clears the damaged slot.
- `gc` previews eligible keys. `gc --apply` takes exclusive ownership and builds a new plan. It protects both release slots and all blobs reachable from those slots or from releases still within the configured retirement grace. After that grace, it can remove recognized objects older than the orphan grace. Missing protected manifests or referenced blobs, along with detected size mismatches, stop the sweep. Unknown keys are ignored. Default grace is seven days from retirement and two days from object modification. Keep provider expiry rules off for the managed prefix.
- A crashed or ambiguous mutation can leave an owner in state. Existing releases are still readable. Pause writers and GC, inspect `status` and verify the current slot before recovery. If a timed-out write actually committed, use the observed active ID. A strongly consistent 404 does not prove that an outstanding request failed.
- Where an owner remains, confirm the old process has exited and all of its object-store mutations have finished. Then run `recover --expected-owner OWNER_ID --confirmed-quiescent`, verify both slots and rerun the plan. For an interrupted sweep use the same retention settings until the sweep is complete. If an ambiguous remote request cannot be confirmed settled, keep the namespace paused and use a fresh isolated namespace for further tests. Ownership has no automatic expiry. [R2 consistency and in-flight writes](https://developers.cloudflare.com/r2/reference/consistency/)

## Quotas and spend assessment

As verified on 7 December 2026, R2 Standard includes **10 GB-month, 1 million Class A and 10 million Class B operations per month**. Standard overages are `$0.015/GB-month`, `$4.50/million A` and `$0.36/million B`. Direct R2 egress is free. Cloudflare rounds up billable units and calculates storage from daily peaks. PUT and LIST are Class A, GET is Class B and individual DELETEs are free under R2 pricing. Authenticated conditional failures can be billable. Infrequent Access has separate rates and a minimum duration, and its usage is outside the included Standard allowance. R2 needs an account and an R2 subscription through checkout. Cloudflare documents an existing billing profile and payment method for CLI/MCP subscription activation. [R2 pricing](https://developers.cloudflare.com/r2/pricing/) · [R2 setup](https://developers.cloudflare.com/r2/get-started/) · [Subscription activation](https://developers.cloudflare.com/changelog/post/2026-11-25-activate-pay-as-you-go-cli-mcp/)

The SQLite ledger admits each managed Class A or B request before executing it and totals attempts over the current UTC day and the prior 31 days to cover a non-calendar billing cycle. A release preflight compares the existing inventory plus missing payload and metadata headroom with the storage cap. It estimates remaining Class A and candidate verification reads. A separate limit covers reads on the serving path, and the ledger tracks backend bytes downloaded for those reads. `status` reports current payload bytes and rolling counts. Each CLI command also emits its own attempted operations. An 80% warning marks threshold crossings. Defaults are 5 GB peak, 300,000 A, 3 million B and 1 million serving reads. The pilot configs reduce these to 200 MB, 10,000 A, 50,000 B and 5,000 serving reads.

Use a persistent runtime and the same ledger path for all clients sharing the pilot budget, on a single host with local SQLite. Keep the `STOP` file beside `usage.sqlite3` to block new managed requests across those clients, or set `MEZOL_STORAGE_DISABLED=1` in a process. In-flight operations can finish. Backup and restore the ledger as operational state. If the ledger goes missing during a pilot, check provider usage before continuing.

The cap reflects this application's attempts and inventory in one namespace. An account bill also reflects other buckets, other clients, billing-cycle alignment, reserved transaction requests, provider-side requests, daily peaks and use of separately billed services. Direct public reads, origin cache misses, crawlers, separately signed requests and another ledger can bypass local controls. Current Cloudflare spending blockers cover Workers and Durable Objects. Budget alerts are informational. Keep the pilot bucket private and reconcile with the R2 dashboard. B2 and mirror integration are deferred because no alternate origin is needed for this pilot, and mirrors would require an availability and redistribution review. [Cloudflare spend controls](https://developers.cloudflare.com/billing/manage/spend-management/) · [R2 metrics](https://developers.cloudflare.com/r2/platform/metrics-analytics/) · [Public R2 access](https://developers.cloudflare.com/r2/buckets/public-buckets/)

### Measured pilot snapshot

One public City Market snapshot on 7 December 2026 had **27 shards plus the index, 2,182,113 source bytes**. Capture took 16.66 s over 28 requests. Both backends produced release `d696277624d24a16cdba3cb5f0fd288fc366e2dfa31bbe9fd3106619da1fad6b` and verified the bytes of all 28 logical paths. One cold probe read state, release manifest and the selected shard, for three Class B operations and 98,212 origin bytes, including 94,256 shard bytes. These are single-run timings on this host.

| Measurement | POSIX local | Moto HTTP S3 |
| --- | ---: | ---: |
| First publish and parity check | 0.048 s | 0.776 s |
| Repeat with parity check | 0.024 s | 0.516 s |
| Cold CLI probe | 0.003 s | 0.182 s |
| First publish attempts | 32 A, 60 B | 32 A, 60 B |
| Exact repeat attempts | 0 A, 61 B | 0 A, 61 B |
| First staged payload and manifest | 29 objects, 2,185,892 bytes | 29 objects, 2,185,892 bytes |
| Stored payload including state | 2,186,069 bytes | 2,186,069 bytes |

### Thirty-day scenarios

The estimates use 16 retained releases and two attempted publications per day, plus a constant peak allowance. Forecast input counts include one manifest. The 20% changed-byte and changed-object assumptions are placeholders until multiple current snapshots are compared. The national size and shard count are a historical baseline. The model counts verification reads for both candidate and prior release on every run. It excludes the pilot's extra byte-for-byte parity pass, deliberate replays, maintenance, probes and other account activity. Two parity passes, one replay and three cold probes per day add about 3,900 Class B requests per month for this 27-store sample. Reconcile that estimate against the rolling ledger.

| Scenario, 100% origin misses | Peak | A | Total B | Included in app defaults | R2 Standard estimate |
| --- | ---: | ---: | ---: | --- | ---: |
| City Market, 20% changed, private verification only | 9.99 MB | 622 | 3,540 | Yes, also within pilot caps | $0 |
| National, 20% changed, 10k users/day × 3 reads | 1.39 GB | 29,955 | 1,173,540 | Yes | $0 |
| National, 20% changed, 10k users/day × 10 reads | 1.39 GB | 29,955 | 3,273,540 | No, serving and Class B | $0 |
| National, 100% changed, 10k users/day × 10 reads | 5.54 GB | 139,046 | 3,273,540 | No, storage, serving and Class B | $0 |
| National, 20% changed, 10k users/day × 40 reads | 1.39 GB | 29,955 | 12,273,540 | No, serving and Class B | $1.08 |

```sh
python -m object_storage forecast --payload-bytes 2185892 --objects 29 \
  --retained 16 --change-percent 20 --runs-per-day 2 --daily-users 0 \
  --cold-reads 3 --miss-percent 100
```

## Private R2 activation and 14-day validation

The real provider phase starts after explicit approval to activate billing and provision an isolated shadow bucket. The existing Pages output remains the comparison target during the pilot.

1. Complete the R2 subscription checkout if needed. Review recent account usage in Billing and R2 Metrics. Create one private Standard bucket named for the City Market shadow. Keep public development access, custom domains and lifecycle expiry disabled. The optional Terraform template covers bucket creation and protects against Terraform destroy. [R2 setup](https://developers.cloudflare.com/r2/get-started/) · [R2 Terraform example](https://developers.cloudflare.com/r2/examples/terraform/)
2. Create a bucket-scoped Object Read & Write S3 token and copy its exact endpoint from the R2 dashboard. Use a separate Object Read token for dedicated probes where practical. Load its credentials through the operator's secret store into `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with `AWS_SESSION_TOKEN` for temporary credentials. Keep credentials out of the repository, config, CLI arguments and evidence. [R2 token setup](https://developers.cloudflare.com/r2/api/tokens/)
3. Copy `infra/object-storage/r2.example.json` outside the checkout. Fill the real endpoint and bucket name and verify the stable runtime directory, rolling quotas and stop file path. Install `infra/object-storage/requirements-s3.txt` in the operator's environment. With that config and `--allow-s3`, run `status` and the same `pilot` dry run as above before passing `--apply`. Save the first observed provider counters, planned release ID and parity output.
4. Over fourteen consecutive days, capture after each available Pages publication, with at most two runs per day. Compare index store IDs, recorded source timestamps and gzip digests, then run the shadow parity check. Record UTC time, source/index hash, active and previous IDs, unchanged/changed objects and bytes, elapsed time, oldest/stale records as present in the source, Class A/B attempts, serving-origin reads, payload inventory, and any failures. Sample three cold shard reads per day with `probe` and reconcile the managed counts with R2 Metrics plus Billing. Record a missed or failed Pages input as such while continuing to serve the last valid shadow.
5. Reapply one exact run per day and confirm zero PUTs. Exercise conditional conflicts and interrupted publication on an isolated test namespace during the pilot. Once two distinct releases exist, roll back a shadow run and verify both the bytes and the unchanged Pages data. On day 8 or later review the GC preview and demonstrate on the isolated test namespace that neither active nor rollback data is eligible.
6. Pass only after fourteen days with no checksum or parity mismatches for accepted snapshots, no lost active or previous release in drills, no out-of-path origin traffic, a reconciled usage record and a measured 30-day forecast below 80% of each assigned application cap. If exact captures or drills are missing, keep the result pending. Stop shadow writes on unexplained provider traffic, unresolved ownership, checksum mismatch or budget exhaustion. Collect the current/previous IDs before deciding whether to resume. Actual R2 latency, billing and 14-day behavior require this phase.
