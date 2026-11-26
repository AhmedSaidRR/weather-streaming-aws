# weather-streaming-aws

A small data-engineering portfolio project: Python ingests current weather for five Egyptian
cities into Amazon S3 as JSON Lines, partitioned by city/date/hour, and the data is catalogued
with AWS Glue and queried with Athena.

## What it does

A Python producer polls the free Open-Meteo API (no API key needed) every 60 seconds by default
for **Alexandria, Aswan, Cairo, Giza and Hurghada**, and publishes one JSON message per city to a
Kafka topic. A Python consumer writes those records to S3 as Hive-partitioned JSONL objects:

```
weather/city=<city>/date=<YYYY-MM-DD>/hour=<HH>/<timestamp>.jsonl
```

Each line holds `city`, coordinates, temperature, humidity, wind, precipitation, observation time
and ingestion time (UTC ISO-8601). The bucket must already exist; the consumer only calls
`put_object` and never creates buckets.

## Architecture

- **Python 3.10+** — producer, consumer and a boto3 storage client in `src/weather_pipeline/`;
  all configuration comes from environment variables.
- **Docker Compose** — single-node Kafka broker; MinIO is available for a local S3 replacement.
- **Amazon S3** — object storage for the JSONL files. The verification run used region
  `eu-north-1`; bucket names are shown here as the placeholder `<your-bucket-name>`.
- **AWS Glue Crawler + Data Catalog** — crawls the `weather/` prefix and registers the `weather`
  table in the `weather_db` database.
- **Athena** — SQL queries over the Data Catalog table.

## Run locally

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env          # fill in your own values
$env:PYTHONPATH = "src"

docker compose up -d                 # Kafka, plus MinIO for local object storage
# Terminal A                         # Terminal B
python -m weather_pipeline.producer  python -m weather_pipeline.consumer
```

On macOS/Linux use `source .venv/bin/activate` and `export PYTHONPATH=src`.

Configuration lives in `.env` (loaded via `python-dotenv`); `.env.example` contains placeholders
only. **Never commit secrets** — `.env` is gitignored, credentials are not printed by the code,
and there is no secrets manager in this project. Set `S3_ENDPOINT_URL=http://localhost:9000` for
local MinIO, or leave it empty to use real AWS S3 with `S3_BUCKET`, `S3_REGION`, `S3_ACCESS_KEY`
and `S3_SECRET_KEY`. Stop the two Python processes with Ctrl+C and run `docker compose down`
when finished. The offline tests are `python -m pytest -q`.

## Analytics

Verified Athena query on database `weather_db`, table `weather`:

```sql
SELECT city, COUNT(*) AS n FROM weather GROUP BY city ORDER BY city;
```

Result — 6 rows for each city:

| city       | n |
|------------|---|
| Alexandria | 6 |
| Aswan      | 6 |
| Cairo      | 6 |
| Giza       | 6 |
| Hurghada   | 6 |

The Glue-crawled table initially had a duplicate `city` column in addition to the partition key.
Because `city` is already a partition key, the duplicate non-partition `city` column was removed
from the table schema so that queries see a single `city` column.

## Scope

This is a small portfolio pipeline: single-node Kafka, no TLS or monitoring, and at-least-once
delivery (a failed write can cause a batch to be reprocessed after a restart).
