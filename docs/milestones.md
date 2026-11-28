# Milestones

## 1. Local pipeline with MinIO — DONE

- [x] `apache/kafka` single-node KRaft broker with healthcheck.
- [x] MinIO server (console on `:9001`) plus init container that creates `weather-raw`.
- [x] Producer polls Open-Meteo every 60 seconds by default, retries with backoff, logs and
      skips API failures instead of crashing, keys messages by city.
- [x] Consumer uses a consumer group, manual commits after a successful batch write, Hive-style
      `city/date/hour` partitions, JSON Lines objects, and a local dead-letter file.
- [x] Offline pytest suite for API parsing, partition paths and JSONL writing.
- [x] Local verification run with Kafka + MinIO (see result below).

**Local verification result:** producer and consumer ran together for ~2.5 minutes with
`POLL_INTERVAL_SECONDS=10` (override used only to gather more sample rows quickly). The run
produced **85 objects / 85 rows** in bucket `weather-raw` — 17 observations for each of the five
cities (17 each), spread over 5 city/date/hour prefixes. Example object:
`weather/city=Alexandria/date=2026-11-26/hour=17/20261126T172213653792Z.jsonl`.
The offline pytest suite passed (6 tests). Each poll returned a single record, so each object
contained one row; the consumer groups larger batches by city and observation hour.

## 2. Same code on real S3 — DONE (verified)

- [x] Use the existing bucket `ahmed-weather-raw-2026` in region `eu-north-1`; no bucket was
      created by the pipeline. The consumer only calls `put_object`.
- [x] Keep credentials in the gitignored `.env`; `.env.example` contains placeholders only.
      No credential value was printed, logged or committed.
- [x] Confirm configuration: an empty `S3_ENDPOINT_URL` makes `storage.make_client()` use the
      default AWS S3 endpoint; `S3_BUCKET` and `S3_REGION` come from the environment. The code
      needed no change for this — the existing settings already behaved this way.
- [x] Fix the local `.env` region from `us-east-1` to `eu-north-1` to match the real bucket.
- [x] Run with Kafka only from Docker (`docker compose up -d kafka`), no MinIO, with
      `POLL_INTERVAL_SECONDS=30` for ~3 minutes, then stop the processes and `docker compose down`.
- [x] Verify via boto3 using `settings.load_settings()` and `storage.make_client()`.
- [x] Update README and this document with the real result.

**AWS verification result:** bucket `ahmed-weather-raw-2026`, region `eu-north-1`, default AWS
S3 endpoint (no custom endpoint). The run produced **30 objects / 30 rows** under `weather/` —
six observations for each of the five cities (`Alexandria`, `Aswan`, `Cairo`, `Giza`,
`Hurghada`), all under `date=2026-11-26/hour=19/`. Example object:
`weather/city=Alexandria/date=2026-11-26/hour=19/20261126T190610881617Z.jsonl`.
Each object contained one row. The ~3-minute run had six producer cycles at a 30-second
interval. Transient Kafka startup messages (`Topic weather.raw not found in cluster metadata`,
`NotCoordinatorError`) resolved once the topic was created; there were no S3 write failures and
no dead-lettered messages.

### Parquet on S3 smoke test

Run on 2026-11-28 with `PYTHONPATH=src python scripts/smoke_parquet_s3.py`. Bucket
`ahmed-weather-raw-2026`, region `eu-north-1`, key
`smoke-test/city=Cairo/smoke_20261128T173747010670Z.parquet`. The script wrote 3 fake Cairo
rows with `write_parquet`, read the object back with `get_object` and
`pyarrow.parquet.read_table`, and checked the row count, columns and `temperature_c` values:
3 rows, 8 columns (`city` omitted as designed), matching temperatures. Result:
**SMOKE TEST PASSED** (exit code 0); the object was left in place. The offline test in
`tests/test_smoke_script.py` passed as part of `python -m pytest -q` (9 tests).

**Cost safety:** keep the poll interval low (30 during verification, 60 by default), use a
least-privilege IAM user scoped to the single bucket, set a billing budget/alarm before creating
resources, do not start the MinIO services for the AWS run, and stop the producer/consumer and
run `docker compose down` when the pipeline is not in use.

## 3. Glue crawler and Data Catalog table — DONE (verified)

- [x] Point a crawler at `s3://<your-bucket-name>/weather/` in region `eu-north-1`.
- [x] Confirm the Hive-style partitions are discovered as `city`, `date`, `hour`.
- [x] Create/verify the `weather` table in the `weather_db` Data Catalog database.

The crawled table initially had a duplicate non-partition `city` column alongside the `city`
partition key. The duplicate column was removed so queries see a single `city` column.

## 4. Athena query — DONE (verified)

- [x] Run a count query per city on the `weather` table.
- [x] Record the verified query in the README "Analytics" section.

Verified query (database `weather_db`, table `weather`):

```sql
SELECT city, COUNT(*) AS n FROM weather GROUP BY city ORDER BY city;
```

Result: 6 rows for each of Alexandria, Aswan, Cairo, Giza and Hurghada.

## 5. Optional Terraform and scheduling — NOT STARTED

- [ ] Terraform for bucket, IAM and crawler (only after milestones 3 and 4 are verified).
- [ ] Scheduler (e.g. EventBridge or a container scheduler) for long-running pipelines.
