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

The same batches are also written as Parquet in the same bucket at `parquet/city=<city>/<timestamp>.parquet`, verified with a smoke test writing to the `smoke-test/` prefix.

Each line holds `city`, coordinates, temperature, humidity, wind, precipitation, observation time
and ingestion time (UTC ISO-8601). The consumer writes to the S3 bucket with `put_object`.

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo API] --> B[Python producer]
    B --> C[Kafka]
    C --> D[Python consumer]
    D --> E[S3 partitioned JSONL]
    E --> F[Glue Crawler]
    F --> G[Data Catalog]
    G --> H[Athena]
```

- **Python 3.10+** — producer, consumer and a boto3 storage client in `src/weather_pipeline/`;
  all configuration comes from environment variables.
- **Docker Compose** — single-node Kafka broker; MinIO is available for a local S3 replacement.
- **Amazon S3** — object storage for the JSONL files. The verification run used region
  `eu-north-1`; bucket names are shown here as the placeholder `<your-bucket-name>`.
- **AWS Glue Crawler + Data Catalog** — crawls the `weather/` prefix and registers the `weather`
  table in the `weather_db` database.
- **Athena** — SQL queries over the Data Catalog table.
- **Terraform** — the S3 bucket, the Glue database and the Glue crawler are managed as code in `terraform/` (adopted with `import` blocks).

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
only. **Never commit secrets** — `.env` is gitignored, credentials are not printed by the code. Set
`S3_ENDPOINT_URL=http://localhost:9000` for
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

A second verified query on database `weather_db`, table `weather`:

```sql
SELECT city, ROUND(AVG(temperature_c),1) AS avg_temp_c, ROUND(MAX(wind_kmh),1) AS max_wind_kmh, ROUND(AVG(humidity_pct),0) AS avg_humidity FROM weather GROUP BY city ORDER BY avg_temp_c DESC;
```

Result — from 30 records (a short sample run):

| city       | avg_temp_c | max_wind_kmh | avg_humidity |
|------------|------------|--------------|--------------|
| Aswan      | 26.3 | 18.7 | 31 |
| Hurghada   | 22.8 | 16.5 | 60 |
| Cairo      | 19.0 | 7.1  | 70 |
| Giza       | 19.0 | 7.1  | 70 |
| Alexandria | 18.5 | 4.9  | 70 |

The Glue-crawled table initially had a duplicate `city` column in addition to the partition key.
Because `city` is already a partition key, the duplicate non-partition `city` column was removed
from the table schema so that queries see a single `city` column.

## Infrastructure as code

The AWS resources are managed with Terraform in `terraform/`. The existing S3 bucket, the Glue
database `weather_db` and the Glue crawler `weather-crawler` were adopted with `import` blocks,
so nothing was recreated. terraform apply has been run and imported all three (3 imported, 0
added, 0 changed, 0 destroyed). The crawler's IAM role is read through a data
source, `prevent_destroy` is set on every adopted resource, and state files and `.terraform/` are
gitignored.

```powershell
cd terraform
terraform init
terraform plan
```
