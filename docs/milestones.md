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

## 2. Same code on real S3 — AWS planned, NOT STARTED

- [ ] Create an AWS account (free tier) and set a billing alarm **before** creating resources.
- [ ] Create a least-privilege IAM user with access limited to the single `weather-raw` bucket.
- [ ] Switch `S3_ENDPOINT_URL` off (empty) and provide real credentials via environment
      variables — **do not commit credentials**.
- [ ] Verify that the same `storage.py` writes partitioned JSONL to S3.

Nothing here has been done. No AWS account or resource was used for milestone 1.

## 3. Glue crawler and Data Catalog table — AWS planned, NOT STARTED

- [ ] Point a crawler at `s3://weather-raw/weather/`.
- [ ] Confirm the Hive-style partitions are discovered as `city`, `date`, `hour`.
- [ ] Create/verify the Data Catalog table and its schema.

`docs/athena_queries.sql` will be added at milestone 4, not before.

## 4. Athena query — AWS planned, NOT STARTED

- [ ] Query average temperature per city per day, e.g. select `city`, `date`,
      `avg(temperature_c)` and group by them, once the Glue table exists.
- [ ] Store the verified query in `docs/athena_queries.sql`.

## 5. Optional Terraform and scheduling — NOT STARTED

- [ ] Terraform for bucket, IAM and crawler (only after milestones 2-4 are verified).
- [ ] Scheduler (e.g. EventBridge or a container scheduler) for long-running pipelines.
