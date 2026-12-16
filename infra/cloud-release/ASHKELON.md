# Independent city retailer partitions

The Ashkelon public catalog pointer referenced SHA-256 d32c998f65b0473ae8d736c344866fe1004caed9cbee0552fe8e18f5fa811ed7 on 9 December 2026. Its actual bytes matched the digest. It listed 14 stores, including two pharmacy banners and two Carrefour identity mismatches. Its newest seller price files were issued on 8 December. The normalized legacy catalog omits package counts and Carrefour rows had intermediary archive provenance. We used its grocery branch directory as a discovery input. The independently audited national directory also identified the three grocery chains and exact branch scopes admitted here. [Ashkelon catalog pointer](https://meniviner.github.io/mezol-ashkelon-feed/latest.json) · [National directory](https://meniviner.github.io/mezol-ashkelon-feed/national-directory.json)

The independent collector verifies an official physical store record in Ashkelon and an exact XML-to-filename match for the chain GLN, subchain and branch. Each source reads the PriceFull and PromoFull files for its configured branches. The compatibility mode without `--source` still builds the original four-branch archive. A fresh digest-verified capture can be reused with `--capture CAPTURE/capture.json`. Release metadata retains observation time, official filename, public URL, hash and byte count. An absent configured branch blocks only the selected source partition. [Shufersal transparency](https://prices.shufersal.co.il/) · [Carrefour transparency](https://prices.carrefour.co.il/) · [Shuk HaYir transparency](https://shuk-hayir.binaprojects.com/) · [Rami Levy transparency](https://url.publishedprices.co.il/login#/RamiLevi) · [Osher Ad transparency](https://url.publishedprices.co.il/login#/osherad)

| Source | Verified branches | Archive key |
| --- | --- | --- |
| `shufersal:shufersal` | Deal Barnea 014, Deal Remez 181 | `ashkelon--7290027600007` |
| `carrefour:carrefour` | Carrefour Hyper 004 and 065 | `ashkelon--7290055700007` |
| `bina:shuk-hayir` | Ashkelon North 005 | `ashkelon--7290058148776` |
| `cerberus:ramilevi` | Ashkelon 056 | `ashkelon--7290058140886` |
| `cerberus:osherad` | Ashkelon 022 | `ashkelon--7290103152017` |

The same collector supports Shufersal Sheli Arlozorov 007 at Arlozorov 53 in Tel Aviv-Yafo. The official registry lists city code 5000 and physical store type 1. `--region tel-aviv --source shufersal:shufersal` collects this branch into `tel-aviv--7290027600007`, whose serving files stay under the logical region `tel-aviv`.

Carrefour and Shuk HaYir source rows can omit the package count. For a known, unweighted GTIN, the compiler can use an explicit whole count from a different retailer whose normalized non-placeholder name, manufacturer and declared package content size agree exactly. Conflicting package counts leave the item scoped to the reporting store. Each derived count carries its witness scope, official filename, SHA-256, public URL and original missing marker with its offer provenance. The compiler does not infer stock from price files. Promotions use the existing deterministic evaluator, with unsupported terms retained as such. History contains source-backed transitions between actually acquired PriceFull versions. Carried or absent price data remains distinct from seller checkout verification.

An independent build can receive `--witness-capture` for previously verified direct files or `--prior-archive ARCHIVE SHA256` for the same partition’s pinned prior release. Prior evidence keeps its original publication and observation timestamps and expires after 48 hours. The compiler verifies the digest, official source, branch scope and fresh timestamps before reusing a prior witness. Missing optional evidence leaves products scoped to their original source and does not require refreshing a sibling retailer.

The existing serving engine reads both the original v1 catalog and optional compact regional postings. Search rows keep the exact ranking fields and barcode postings keep the GTIN and product ID. Returned rows hydrate from a bounded hash shard of product metadata. A compact store groups promotion records into 16 buckets so quoting a product reads only the buckets containing its linked promotions. Search mode, result schema and cursor binding remain compatible. Region manifests are capped at eight ZIPs and 64 MB aggregate. Each ZIP is limited to 24 MB. The change lets a measured whole-city ZIP fit without dropping valid prices and keeps the overall release limit. The writer validates ZIP paths and hashes, stages missing regions, reuses retained verified blobs by digest and commits only after the provider confirms the candidate.

```sh
PYTHONPATH=. python infra/cloud-release/ashkelon.py OUT
PYTHONPATH=. python infra/cloud-release/ashkelon.py OUT --source carrefour:carrefour
PYTHONPATH=. python infra/cloud-release/ashkelon.py OUT --region tel-aviv --source shufersal:shufersal
PYTHONPATH=. python infra/cloud-release/publish_regional.py --describe OUT/ashkelon.zip
PYTHONPATH=. python infra/cloud-release/publish_regional.py OUT/ashkelon.zip OUT/ness-ziona.zip
```

Run the final command only from the protected publisher context with its configured role. Existing fresh descriptors omitted from a publication are retained. The separately managed Good Pharm 970 shadow workflow and journal remain independent.

## Independent refresh status and provenance

`refresh_partitions.py` reports publication and collection separately. For manual runs exit 0 means all attempted sources passed. Scheduled GitHub runs also return 0 with a warning for a verified partial refresh and retain the partial JSON status. Exit 2 means at least one succeeded and at least one failed or was held because its source baseline was older. The healthy candidates commit before that exit. Exit 1 covers an unsuccessful refresh, including a failed release gate. Check the JSON `publication` and `release_id` before retrying a partial refresh.

The active v2 manifest still consists of `schema` and `regions`. The JSON run report carries the proposed `partition_provenance_v1` object. During an authorized refresh, `--shadow-manifest PATH` also saves a local v2 envelope containing the object for compatibility testing. The object has its own `schema_version` of 1 and binds to the existing release ID and checked time. Its release ID identifies the active manifest bytes, while the local fixture has its own distinct digest.

Partition entries record source ID, archive digest, source publication and archive generation, validity, attempt result, failure code, last verified direct PriceFull fetch, and history availability. Validity ends 48 hours after the effective archive's original price baseline, inclusive. A newer fetch can be recorded while an older candidate is held, without advancing the effective archive's baseline or validity. Unavailable partitions carry null evidence. Legacy archives, unattempted archives, and retained archives with unavailable evidence can have unknown history and no last direct success time. A loaded history with zero events is distinct from missing history. The publisher preserves the underlying archive bytes.

The release gate keeps the active release and its immediate predecessor. A targeted rollback requires the exact active ID and an eligible predecessor for the selected partition. It restores that descriptor and archive, including their original timestamps and history, while leaving sibling partitions pinned. An absent or expired predecessor fails before staging. W02 must accept the old envelope and the shadow object on the pinned reader before any activation. A publisher downgrade can continue using the existing v2 manifest.
