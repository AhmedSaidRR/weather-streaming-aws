# weather-streaming-aws

A small data-engineering portfolio project by **Ahmed** (junior data engineer, Cairo).

Current status: **Milestones 1 and 2 are done.** The same Python pipeline runs locally with Kafka
and MinIO, and it has been verified writing real objects to an AWS S3 bucket in `eu-north-1`.
Glue, the Data Catalog and Athena are **not started** — see
[docs/milestones.md](docs/milestones.md).

## What this is

A weather data streaming pipeline. A Python producer polls the free Open-Meteo API for current
weather in five Egyptian cities every 60 seconds (configurable), publishes one JSON message per
city to a Kafka topic, and a consumer writes batches to object storage as Hive-partitioned
JSON Lines files. The storage client is boto3: with `S3_ENDPOINT_URL` set it talks to local MinIO;
with `S3_ENDPOINT_URL` empty it talks to real AWS S3 using the bucket and region from the
environment. The bucket must already exist — the consumer never creates buckets.

```
   +----------------+      HTTPS every 60s      +------------------+
   |  Open-Meteo    |  -----------------------> |  Python producer |
   |  current API   |  (no API key required)    |  (poll + retry)  |
   +----------------+                           +--------+---------+
                                                        | key = city
                                                        v
                                               +------------------+
                                               | Kafka weather.raw|
                                               | single-node KRaft|
                                               +--------+---------+
                                                        | consumer group
                                                        | commit after write
                                                        v
                                               +------------------+
                                               | Python consumer  |
                                               +--------+---------+
                                                        | boto3 put_object
                                                        v
                     +----------------------------------------------------------+
                     | MinIO bucket weather-raw (local) OR existing AWS S3      |
                     | bucket (real S3): weather/city=Cairo/date=YYYY-MM-DD/    |
                     |                  hour=HH/<timestamp>.jsonl              |
                     +----------------------------------------------------------+

   Malformed Kafka messages -> local data/dead_letter.jsonl
   Glue crawler / Data Catalog / Athena: NOT STARTED
```

Message schema (one JSON object per Kafka record):

`city`, `latitude`, `longitude`, `temperature_c`, `humidity_pct`, `wind_kmh`,
`precipitation_mm`, `observed_at`, `ingested_at` — both timestamps are UTC ISO-8601.

## Credits

Architecture idea based on
[darshilparmar/stock-market-kafka-data-engineering-project](https://github.com/darshilparmar/stock-market-kafka-data-engineering-project).
The code, data source, configuration and documentation in this repository are my own; no code was
copied from that project.

## Prerequisites

- Windows PowerShell (commands below) or an equivalent shell
- Docker Desktop with the Compose plugin, running
- Python 3.10+ (tested here with Python 3.14)
- Internet access to `api.open-meteo.com` (no API key needed)
- For the local run: the official `minio/minio` and `minio/mc` Docker Hub repositories are no
  longer published (404), so Compose uses `bitnamilegacy/minio` (same MinIO server) and
  `bitnamilegacy/minio-client` (same `mc` client). If the official images become available
  again, change those two `image:` lines back.
- For the AWS run: an existing S3 bucket, and an IAM user allowed to list that bucket and to
  put/get objects in it. Credentials stay in the gitignored `.env` — never commit them.
- `gh` (GitHub CLI) only if you need to publish the repository

## Setup (both runs)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
$env:PYTHONPATH = "src"
```

Replace the placeholders in `.env` before running. Both terminals need the venv activated and
`$env:PYTHONPATH = "src"` set. On macOS/Linux use `source .venv/bin/activate` and
`export PYTHONPATH=src`.

## Milestone 1: run locally with Kafka + MinIO

In `.env`, set `S3_ENDPOINT_URL=http://localhost:9000`, `S3_BUCKET=weather-raw`, the dummy MinIO
credentials, and matching `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

```powershell
docker compose up -d                  # Kafka, MinIO and the bucket-init container
docker compose ps                     # all three services healthy / exited 0

# Terminal A
python -m weather_pipeline.producer
# Terminal B
python -m weather_pipeline.consumer
```

Stop both with Ctrl+C, then `docker compose down`. To browse the objects, open
<http://localhost:9001> and sign in with the `.env` MinIO values, then open the `weather-raw`
bucket and the `weather/city=Cairo/date=YYYY-MM-DD/hour=HH/` prefixes. The offline tests are
`python -m pytest -q` (6 tests, no Kafka, S3 or network needed).

## Milestone 2: run the same code on real AWS S3 (verified)

In `.env`, leave `S3_ENDPOINT_URL=` **empty**, set `S3_BUCKET` to your existing bucket and
`S3_REGION` to its region, and put the IAM user's access key / secret in `S3_ACCESS_KEY` /
`S3_SECRET_KEY`. The consumer only ever calls `put_object`; it does not call `CreateBucket`.

Only Kafka is needed from Docker — do **not** start MinIO:

```powershell
docker compose up -d kafka
$env:POLL_INTERVAL_SECONDS = "30"     # keep API calls and S3 requests low

# Terminal A
python -m weather_pipeline.producer
# Terminal B
python -m weather_pipeline.consumer
```

Run for a few minutes, stop both processes with Ctrl+C, then `docker compose down`.

Verification used the project's own `settings.load_settings()` and `storage.make_client()`
(boto3), listed objects with prefix `weather/`, and counted non-empty JSONL lines. No credential
values were printed or committed.

```text
bucket=ahmed-weather-raw-2026  region=eu-north-1  endpoint=AWS S3 (default)
objects=30
rows=30
per_city={'Alexandria': 6, 'Aswan': 6, 'Cairo': 6, 'Giza': 6, 'Hurghada': 6}
example_key=weather/city=Alexandria/date=2026-11-26/hour=19/20261126T190610881617Z.jsonl
```

The run lasted about 3 minutes with `POLL_INTERVAL_SECONDS=30` (six cycles x five cities). One
object was written per Kafka record, so each object held one row. Transient Kafka startup messages
(`Topic weather.raw not found in cluster metadata`, `NotCoordinatorError`) appeared before the
topic was created and resolved themselves; there were no S3 write failures and no dead-lettered
messages.

To check a bucket yourself without printing secrets:

```powershell
$env:PYTHONPATH = "src"
python -c "from weather_pipeline.settings import load_settings; from weather_pipeline.storage import make_client; s=load_settings(); print(make_client(s).list_objects_v2(Bucket=s.bucket, Prefix='weather/', MaxKeys=1)['Contents'][0]['Key'])"
```

## Cost safety

- The AWS Free Tier covers a small amount of S3 storage and requests, but it is not unlimited and
  free-tier eligibility depends on the account. Assume nothing is free forever.
- Set an AWS **billing budget/alarm before** creating resources, and keep the IAM user scoped to
  one bucket with only list/put/get permissions.
- Keep `POLL_INTERVAL_SECONDS` reasonable (30 during the verification, 60 by default) so the
  producer does not hammer the API or create excessive objects/requests.
- **Stop the pipeline when not in use**: Ctrl+C both Python processes and run `docker compose down`.
  A long-running producer keeps making requests and adding objects even when nobody is watching.
- The local MinIO services are unnecessary for the AWS run; start only `docker compose up -d kafka`.

## Milestone checklist

Milestones are described in detail in [docs/milestones.md](docs/milestones.md).

- [x] **1 — Local pipeline**: Open-Meteo -> Kafka -> consumer -> MinIO JSONL, tests, docs.
- [x] **2 — Real S3**: verified 30 objects / 30 rows in `ahmed-weather-raw-2026` (`eu-north-1`).
- [ ] **3 — Glue crawler / Data Catalog**: not started.
- [ ] **4 — Athena query** for average temperature per city per day: not started.
- [ ] **5 — Optional Terraform and scheduling**: not started.

## What is not done yet

- No Glue crawler, Data Catalog table, Athena queries, Terraform or scheduler — milestones 3-5.
- No production hardening: Kafka is single-node, no TLS, no monitoring, no schema registry.
- Credentials are read only from the local gitignored `.env`; there is no secrets manager.
- Delivery is at-least-once: if an object write fails, offsets are not committed, so a restart
  can reprocess (and duplicate) a batch.
- Partitioning uses the observation time reported by the API, not the ingestion time.
- Only five cities, polled sequentially.

Verification notes for both runs are in [docs/milestones.md](docs/milestones.md).
