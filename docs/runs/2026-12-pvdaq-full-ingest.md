# PVDAQ full ingest, local stack: 2026-12-10 to 2026-12-13

Scope: OEDI `pvdaq/2023-solar-data-prize`, five sites, ingested into the **local** stack only
(Azurite bronze container, Service Bus emulator, Azure Table emulation). Nothing here touched real Azure.

Method: S3 listing (key, size) compared with bronze objects. Each bronze CSV was streamed in 4 MB
chunks and its SHA-256 compared with `ingestion.checksum` in its `metadata.json`. No file was
re-downloaded from S3. Each sidecar was validated against `metadata-file.v1.json`. Events were matched
to blobs by `data.storage_path`. Raw per-site results: `2026-12-pvdaq-full-ingest.partial.json`.

## Result per site

| | 9068 | 2105 | 2107 | 7333 (`5_min`) | 9069 | Total |
|---|---|---|---|---|---|---|
| Listed in source | 14 | 15 | 13 | 48 | 3,087 | 3,177 |
| Excluded by config | 0 | 0 | 0 | 8 | 0 | 8 |
| Expected in bronze | 14 | 15 | 13 | 40 | 3,087 | 3,169 |
| Bronze objects (CSV + sidecar) | 33 | 30 | 26 | 80 | 6,174 | 6,343 |
| Bronze CSVs | 19 | 15 | 13 | 40 | 3,087 | 3,174 |
| Size mismatches | 0 | 0 | 0 | 0 | 0 | 0 |
| Hash mismatches | 0 | 0 | 0 | 0 | 0 | 0 |
| Invalid sidecars | 0 | 0 | 0 | 0 | 0 | 0 |
| Missing in bronze | 0 | 0 | 0 | 0 | 0 | 0 |
| Unexpected in bronze | 0 | 0 | 0 | 0 | 0 | 0 |
| Extra `_vN` versions | 5 | 0 | 0 | 0 | 0 | 5 |
| CSVs with no event | 19 | 15 | 0 | 0 | 0 | 34 |
| CSVs with more than one event | 0 | 0 | 0 | 0 | 0 | 0 |
| Tracking rows `completed` | 14 | 15 | 13 | 40 | 3,087 | 3,169 |
| Bytes hashed | 3.11 GB | 0.21 GB | 1.09 GB | 9.51 GB | 25.53 GB | 39.4 GB |

Excluded by `PVDAQ_HISTORICAL_EXCLUDE_FILES=7333:_dc_` (site 7333 only, 8 files, about 22 GB):
`7333_5_min_dc_20160101_20161231.csv`, `..._20170101_20171231.csv`, `..._20180101_20181231.csv`,
`..._20190101_20191231.csv`, `..._20200101_20201231.csv`, `..._20210101_20211231.csv`,
`..._20220101_20221231.csv`, `..._20230101_20231231.csv`.

Files skipped as already ingested, by the last dispatch pass per site (`discovered` minus `to_ingest`):

| Site | Discovered | Skipped | Sent |
|---|---|---|---|
| 9068 | 14 | 14 | 0 |
| 2105 | 15 | 15 | 0 |
| 2107 | 13 | 0 | 13 |
| 7333 | 40 | 0 | 40 |
| 9069 | 3,087 | 2,922 | 165 |

Site 9069 took three passes: 3,087 sent, then 1,679 after a stall, then 165. In total, 9069 skipped
1,408 files in the second pass and 2,922 in the third.

### Overwrites: none happened

Bronze completeness and hash matches are the proof. On every site, each expected file is present in
bronze (0 missing), has the source size (0 size mismatches) and a SHA-256 equal to the checksum in its
`metadata.json` (0 hash mismatches), and no object is unexpected (0). An overwritten or truncated blob
would show up as a size or hash mismatch. The 5 extra `_v2` files on 9068 sit beside their `_v1` files
and are byte-identical to them, so no existing blob was altered.

Corroboration only: the current `ingestion-func` container's log contains 0 "Refusing to overwrite"
lines. That log covers the 2107, 7333 and 9069 runs. The 9068 and 2105 runs of 2026-12-10 ran in an
earlier container instance and are not in it, so the log is not part of the evidence for them.

## Events: 3,140 captured against 3,169 listed

The figure "1,679 events" is not the file total. It is the collector's in-memory counter since its last
restart. The collector's JSONL holds **3,140 events, all schema-valid, 3,140 unique IDs**, and each
matches a bronze CSV.

3,169 expected files minus 3,140 events leaves **29 files with no event: all of 9068 (14) and all of
2105 (15)**. Both sites were ingested on 2026-12-10 (9068 from 23:03 to 23:12 UTC, 2105 from 23:38 to
23:40 UTC), before the collector existed. No consumer reads `raw-energy-events` in this stack, the
emulator expires messages after 1 hour and loses queued messages on restart, so those 29 events were
never captured. The files are in bronze and their tracking rows say `completed` (written after the
event is published), so the events were emitted but not kept. 9068 shows 19 CSVs without an event
because 5 of its datasets have a second `_v2` file from an earlier test trigger.

Sites 2107 (13), 7333 (40) and 9069 (3,087) have exactly one event per CSV.

## Duplicate versions (5, all site 9068)

Five 9068 datasets have `_v1` and `_v2` CSVs. SHA-256, streamed in 4 MB chunks, v1 against v2:

| Dataset | Size (bytes) | v1 = v2 | v1 written | v2 written |
|---|---|---|---|---|
| `irradiance_data_20240101_20250430` | 6,720,619 | identical (`f3817d24…`) | 23:06:13 | 23:10:09 |
| `meter_data_20240101_20250430` | 14,933,441 | identical (`be666291…`) | 23:06:18 | 23:10:17 |
| `meter_pf` | 32,820,282 | identical (`668812ce…`) | 23:06:26 | 23:10:25 |
| `tracker` | 869,540,313 | identical (`b8ea2b1d…`) | 23:09:47 | 23:12:05 |
| `tracker_data_20240101_20250430` | 188,313,278 | identical (`e840e8bb…`) | 23:10:05 | 23:12:41 |

Times are UTC on 2026-12-10. **The source did not change.** The content is byte-identical, the sizes
equal the S3 sizes, and the S3 `LastModified` values (2024-01-02 and 2025-06-27) are long before the
ingest, so there was nothing new to fetch.

**Idempotency did not fail as designed, but it did leave a gap that caused a duplicate download.**
`FileTrackingStore` skips a file only when its status is `completed` with matching size and
`LastModified`. I triggered a second dispatcher run while these files were still `queued` or
`processing` from the first run, so the dispatcher saw them as unfinished and enqueued them again. The
worker then wrote the next version (`_v2`) instead of refusing, and `completed` was recorded for both.
The tracking row cannot tell "in flight" from "needs redoing", so the duplicate was accepted. The
`EnqueuedAt` on each base row (23:06:12 to 23:06:16) is from the second dispatch, which overwrote the
first one's, so the exact first-dispatch times cannot be reconstructed from the table. I did not
change this behavior. No such duplicates occurred in the final run, because I waited for each batch
to drain and disabled the container's own timer.

## Dead-lettered message (1)

- File: `pvdaq/2023-solar-data-prize/9069_OEDI/data/9069_Inverter DC Input_18.02_DC CURRENT (A).csv`
- Reason code: `dataset_failure`
- Failure: S3 connection closed mid-body, "peer closed connection without sending complete message body
  (received 6,781,884 bytes, expected 19,427,420)", at 2026-12-13 20:28 UTC.
- Retry: re-dispatched on the next feeder pass (enqueued 21:09 UTC) and **completed at 21:11 UTC**:
  19,427,420 bytes, `_v1`, hash recorded, one event. It is among the verified files above.
- The failed attempt wrote no complete blob (no `_v2`, no size or hash mismatch).
- The message had already been drained from the `pvdaq-dead-letter` queue by the collector. Its
  content is in Appendix A. The scratch copy was deleted after it was recorded here.

## Naming evidence (for the R2.7 question)

- 3,169 expected source files map to **3,169 distinct dataset directories, 0 collisions**
  (9068: 14, 2105: 15, 2107: 13, 7333: 48 incl. excluded, 9069: 3,087).
- 3,082 of the 3,087 9069 file names contain spaces or parentheses, for example
  `9069_Inverter DC Input_18.02_DC CURRENT (A).csv`. They landed unchanged as dataset directories
  and blob names, were stored and read back, and their hashes match. No refusals or failures were
  attributable to these characters. The one dead letter was a network failure, not a naming one.
- Each file is its own dataset: date-range suffixes (`_20240101_20250430`) stay in the dataset name,
  so datasets are per file, not per logical series.
- This run shows the current naming works end to end in the local stack. It does not show whether
  the R2.7 change is needed. I found nothing about R2.7 in this repo, so I make no claim either way.

## Baseline for later measurement (local stack, single worker, `maxConcurrentCalls: 1`)

- Total ingested: 3,169 files, 39.4 GB.
- Site 9069: batches of up to 150 files took about 8.5 to 9.8 min each (roughly 15 to 18 files/min,
  about 1.2 to 2.7 MB/s with files averaging 8 MB). The full 9069 run is spread over three passes with
  gaps from machine sleep.
- Site 7333 (9.5 GB, 40 files): about 24 min (15:51 to 16:15 local). Site 2107 (1.1 GB): about 3 min.
- The Service Bus emulator caps message TTL at 1 hour, so enqueueing was throttled in batches. The
  real dispatcher was not used.

## Open items

- 29 events for 9068 and 2105 were not captured (cause above) and have **not** been replayed.
  Rerunning those sites through the dispatcher would create more `_v2` duplicates.
- The overwrite-refusal log count does not cover the 2026-12-10 runs. The overwrite finding rests on
  the bronze checks, not on the log.
- Everything above ran against the local stack only. The stack is stopped; the volumes are kept.

## Appendix A: dead-lettered message (verbatim)

Queue `pvdaq-dead-letter`, message subject `dataset_failure`, captured by the collector:

```json
{"subject": "dataset_failure", "body": "{\"correlation_id\": \"9dff5087-d6e6-4d10-857b-5aa59b095e44\", \"error_type\": \"dataset_failure\", \"file_reference\": \"pvdaq/2023-solar-data-prize/9069_OEDI/data/9069_Inverter DC Input_18.02_DC CURRENT (A).csv\", \"failure_reason\": \"Failed to upload https://oedi-data-lake.s3.amazonaws.com/pvdaq/2023-solar-data-prize/9069_OEDI/data/9069_Inverter DC Input_18.02_DC CURRENT (A).csv \\u2192 source=pvdaq/dataset=9069_Inverter DC Input_18.02_DC CURRENT (A)/ingestion_date=2026-12-13/9069_Inverter DC Input_18.02_DC CURRENT (A)_v1.csv: peer closed connection without sending complete message body (received 6781884 bytes, expected 19427420)\"}"}
```
