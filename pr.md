## What changed

- **Per-site folder variants.** `PVDAQ_HISTORICAL_SITE_IDS` accepts `<id>:<variant>`, which reads the folder `<id>_<variant>_OEDI`. `7333:5_min` reads `7333_5_min_OEDI`. The site ID in work items and events stays `7333`.
- **File exclusion.** New optional `PVDAQ_HISTORICAL_EXCLUDE_FILES`, entries `<id>:<substring>`, matched against the file name only. `7333:_dc_` skipped 8 DC files (about 22 GB).
- **Endpoint from the real S3 key.** The sidecar `endpoint` is now the parent path of the S3 key instead of a hardcoded `{site_id}_OEDI`, so it is correct for variant folders.
- **Site 2105 added** to the site list, config template and README.

## Evidence

Local stack only (Azurite and the Service Bus emulator), no real Azure. Full report: `docs/runs/2026-12-pvdaq-full-ingest.md`.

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

Tests: 326 passed, 1 skipped (the Azurite test, which needs a live Azurite). `ruff check` and `ruff format` are clean.

## Known issues, not fixed here

- **`_v2` duplicates (5, all site 9068).** A second dispatcher run re-queued files that were still in flight, because the tracking store skips only `completed` files. The `_v2` files are byte-identical to `_v1`. Follow-up: TODO link the task.
- **29 files without events (all of 9068 and 2105).** Their events were emitted but not captured, because those two sites were ingested before the test collector existed and the emulator expires messages after 1 hour. The files are in bronze and completed. Not replayed. Follow-up: TODO link the task.

## Caveat

Site ID `7333` now means the 5-minute variant (`7333_5_min_OEDI`, DC files excluded), not the 7333 folder that was in the old config. The old 7333 data (392 GB) is not ingested.
