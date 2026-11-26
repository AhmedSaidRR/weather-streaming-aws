# weather-streaming-aws

A small data-engineering portfolio project by **Ahmed** (junior data engineer, Cairo).

Current status: **Milestone 1 only — the pipeline runs locally with Kafka and MinIO.**
Everything AWS-related is **planned**; no AWS account, IAM user, bucket, Glue job or Athena query
has been created or verified yet.

## What this is

A weather data streaming pipeline. A Python producer polls the free Open-Meteo API for current
weather in five Egyptian cities every 60 seconds (configurable), publishes one JSON message per
city to a Kafka topic, and a consumer writes batches to object storage as Hive-partitioned
JSON Lines files. Local object storage is MinIO via an S3-compatible boto3 client, so the same
storage code can later point at real S3 by changing environment variables.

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
                                    +-----------------------------------------+
                                    | MinIO bucket: weather-raw               |
                                    | weather/city=Cairo/date=YYYY-MM-DD/     |
                                    |        hour=HH/<timestamp>.jsonl        |
                                    +-----------------------------------------+
                                                         |
                                                         | AWS planned
                                                         v
                                       Glue crawler -> Data Catalog -> Athena
                                                (milestones 3 and 4)

   Malformed Kafka messages -> local data/dead_letter.jsonl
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
- Note: the official `minio/minio` and `minio/mc` Docker Hub repositories are no longer
  published (404), so Compose uses `bitnamilegacy/minio` (same MinIO server) and
  `bitnamilegacy/minio-client` (same `mc` client). If the official images become available
  again, change those two `image:` lines back.
- Internet access to `api.open-meteo.com` (no API key needed)
- `gh` (GitHub CLI) only if you want to publish the repository later

## Run it locally (exact commands)

From the repository root:

```powershell
# 1. Python environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

# 2. Local secrets file (dummy local values; .env is ignored by git)
Copy-Item .env.example .env

# 3. Start Kafka, MinIO and the bucket-init container
docker compose up -d
docker compose ps              # all three services should be healthy / exited 0

# 4. Make the src package importable in this shell
$env:PYTHONPATH = "src"

# 5. Terminal A: producer (ctrl+C to stop)
python -m weather_pipeline.producer

# 6. Terminal B: consumer (ctrl+C to stop)
python -m weather_pipeline.consumer
```

Both terminals need `.\.venv\Scripts\Activate.ps1` and `$env:PYTHONPATH = "src"` set.
To collect more observations in a short demo, lower the interval before starting the producer:

```powershell
$env:POLL_INTERVAL_SECONDS = "10"
```

The default is 60 seconds. On macOS/Linux use `source .venv/bin/activate` and
`export PYTHONPATH=src` instead.

### See the files in MinIO

1. Open <http://localhost:9001> in a browser.
2. Sign in with the values from `.env` (`MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`).
3. Open the `weather-raw` bucket and browse
   `weather/city=Cairo/date=2026-11-26/hour=17/` — each `.jsonl` file contains one batch of rows.

Alternatively list objects from the shell (the init container exits after creating the bucket,
so use a fresh `mc` container; update credentials if you changed `.env`):

```powershell
docker run --rm --network weather-streaming-aws_default `
  -e MC_HOST_local=http://minioadmin_local:minioadmin_local_secret@minio:9000 `
  bitnamilegacy/minio-client:latest mc ls --recursive local/weather-raw
```

In the local verification run each Kafka poll returned one record, so each object held one row.
The consumer groups records by city and observation hour, so a larger batch produces one file
per group with several rows.

### Run the tests

```powershell
python -m pytest -q
```

All tests are offline: they use a saved API response, a fake S3 client and no Kafka or network.

### Stop

```powershell
# stop the Python processes with ctrl+C in their terminals, then:
docker compose down
```

Add `-v` to `docker compose down -v` if you also want to delete Kafka and MinIO data volumes.

## Milestone checklist

Milestones are described in detail in [docs/milestones.md](docs/milestones.md).

- [x] **1 — Local pipeline**: Open-Meteo -> Kafka -> consumer -> MinIO JSONL, tests, docs.
- [ ] **2 — Real S3**: AWS planned (free tier, least-privilege IAM user, billing alarm first).
- [ ] **3 — Glue crawler / Data Catalog**: AWS planned.
- [ ] **4 — Athena query** for average temperature per city per day: AWS planned.
- [ ] **5 — Optional Terraform and scheduling**: not started.

## What is not done yet

- No AWS resources exist; **AWS planned** for milestones 2-4. This project does not demonstrate
  AWS experience — it is a local pipeline prepared for a future AWS move.
- No Glue crawler, Data Catalog table, Athena queries or Terraform.
- No production hardening: Kafka is single-node, credentials are local dummy values, no TLS,
  no monitoring, no schema registry, no orchestration/scheduler.
- Delivery is at-least-once: if an object write fails, offsets are not committed, so a restart
  can reprocess (and duplicate) a batch.
- Partitioning uses the observation time reported by the API, not the ingestion time.
- Only five cities, polled sequentially.

Verification notes from the local milestone-1 run are in [docs/milestones.md](docs/milestones.md).
