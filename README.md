# opendigger-scopedb

Incremental mirror, historical backfill, and taxonomy label sync pipeline that ingests OpenDigger's public Cloudflare R2 GitHub event archives (`https://gharchive.open-digger.net/`) and `labeled_data/` taxonomy (`https://github.com/X-lab2017/open-digger`) into ScopeDB (`scopedb.opendigger`).

## Architecture & Deduplication

1. **Idempotent Per-Hour Checkpoints (`opendigger.ingest_checkpoints`)**: Every ingested event carries its source `archive_hour` (`YYYY-MM-DD-H`). Before loading an hour, the syncer checks `ingest_checkpoints`. Hours already marked `completed` with a matching manifest hash are skipped.
2. **Safe Recovery on Interrupted Runs**: Before deleting or uploading an hour, the syncer persists `status = 'in_progress'`. If a previous run failed or timed out mid-hour (`in_progress` or `failed`), or when `--force` is passed, the syncer runs `DELETE FROM opendigger.github_events WHERE archive_hour = '<hour>'` before re-ingesting that hour cleanly. Uncertain HTTP `5xx`/disconnect responses on `/ingest` are never blindly retried on the same batch; instead the hour is marked `failed` for clean whole-hour replay on the next run (only guaranteed-uncommitted HTTP `429` responses are retried).
3. **In-Hour Deduplication & Serialized Workflows**: Each hourly file is deduplicated by `event_id` in memory before batch upload, and both event workflows share the same `concurrency.group` (`opendigger-scopedb-sync`) with `cancel-in-progress: false` so hourly catchups and manual backfills never double-write the same hour.
4. **Zero Query-Time Deduplication Tax on the Main Table**: `github_events` stores raw events partitioned into fixed 24-hour UTC buckets (`floor(event_time, n => 24, unit => 'hour')`) without a table-level `DISTINCT ON` scan penalty. When strict cross-hour deduplication (including edge cases such as late-committing disconnected writes) is needed on a narrow query, query the `opendigger.github_events_dedup` view.
5. **UTC-Day Grouped Gzipped Batches**: During hourly ingestion, rows are bucketed by their `event_time` UTC calendar day before packing ~12 MiB uncompressed gzipped `/ingest` batches. This aligns each batch with a single 24-hour partition so delayed events from prior days do not fragment every batch into tiny S3 files.
6. **Pre-Expanded OpenDigger Labels (`labels`, `flatten_labels`, `label_hierarchy`)**: The `sync-labels` subcommand streams OpenDigger's `labeled_data/` YAML tree, resolves relative and absolute label references, recursively merges platform entities, and refreshes `labels`, `flatten_labels`, and `label_hierarchy` in ScopeDB.

## Configuration

Configure the GitHub Actions repository variable and secret:

```bash
gh variable set SCOPEDB_ENDPOINT --body "https://ap-southeast-1.aws.scopedb.cloud" -R tisonkun/opendigger-scopedb
gh secret set SCOPEDB_API_KEY -R tisonkun/opendigger-scopedb
```

Optional repository variables (with defaults):

| Variable | Default | Purpose |
| --- | --- | --- |
| `SCOPEDB_ENDPOINT` | `https://ap-southeast-1.aws.scopedb.cloud` | ScopeDB workspace API base URL |
| `SCOPEDB_DATABASE` | `scopedb` | Target ScopeDB database |
| `SCOPEDB_SCHEMA` | `opendigger` | Target ScopeDB schema |

## Local Usage

```bash
export SCOPEDB_ENDPOINT="https://ap-southeast-1.aws.scopedb.cloud"
export SCOPEDB_API_KEY="<your-api-key>"

# Preview or apply the catalog definition
go run ./cmd/sync apply-catalog

# Catch up missing hours from the past 24 hours (skipping the latest 2 hours)
go run ./cmd/sync catchup --lookback-hours 24 --lag-hours 2 --ensure-catalog

# Backfill a specific UTC hour range (inclusive)
go run ./cmd/sync backfill --from 2026-12-01-0 --to 2026-12-07-23 --workers 4 --ensure-catalog

# Sync OpenDigger labeled_data/ taxonomy (or pass --dry-run to validate locally without writing)
go run ./cmd/sync sync-labels --ensure-catalog
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
