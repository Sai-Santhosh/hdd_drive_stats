# HDD Drive Stats Iceberg Lakehouse Pipeline

Convert the Backblaze Drive Stats dataset (zipped daily CSV snapshots) into an **Apache Iceberg** table with **Parquet** data files, stored in an **S3-compatible object store** (e.g., Backblaze B2). The pipeline is built to be **append-friendly**, **schema-drift tolerant**, and **repeatable**.

---

## What this project does

- Downloads Backblaze Drive Stats ZIP archives (annual + quarterly releases)
- Reads daily CSV snapshots with **PyArrow**
- Normalizes column types (including `smart_*` fields)
- Writes/append partitions to an **Iceberg table** using **PyIceberg**
- Stores Iceberg **metadata + Parquet files** in your destination bucket
- Logs table stats (rows, files, size) so runs are diagnosable

---

## Architecture

```mermaid
flowchart LR
  A[Backblaze Drive Stats ZIPs<br/>https://f001.backblazeb2.com/file/Backblaze-Hard-Drive-Data/] -->|HTTP GET| B[Downloader + ZIP Reader<br/>requests + ZipFile]
  B --> C[Daily CSV Reader<br/>pyarrow.csv.read_csv]
  C --> D[Normalize + Clean<br/>- date normalization<br/>- drop all-null cols<br/>- smart_* int64 casting]
  D --> E{Iceberg table exists?}
  E -- No --> F[Create Iceberg table<br/>PyIceberg Catalog (in-memory)<br/>Partition: month(date)]
  E -- Yes --> G[Load & Inspect table<br/>read latest metadata.json<br/>inspect partitions/files]
  F --> H[Monthly accumulator<br/>concat daily tables per month]
  G --> H
  H --> I{Schema drift detected?}
  I -- Yes --> J[Update schema<br/>union_by_name(new fields)]
  I -- No --> K[Keep current schema]
  J --> L[Append data<br/>table.append(pa.Table)]
  K --> L
  L --> M[(Object Store Bucket<br/>S3-compatible)]
  M --> N[Iceberg metadata<br/>/metadata/*.metadata.json]
  M --> O[Parquet data files<br/>partitioned by month]
  M --> P[Logs + table stats<br/>rows/files/bytes]
```

> GitHub renders Mermaid diagrams automatically in most cases.  
> If your renderer doesn’t support Mermaid, see the ASCII fallback below.

### ASCII fallback diagram

```
Backblaze ZIPs
   |
   v
Download + unzip (requests/ZipFile)
   |
   v
PyArrow CSV -> normalize/clean -> monthly accumulate
   |                         \
   |                          -> schema drift? -> union_by_name()
   v
PyIceberg append()  (partition: month(date))
   |
   v
S3-compatible bucket (Iceberg metadata + Parquet files)
```

---

## Key design choices

### 1) Iceberg partitioning (by month)
The table is partitioned using `MonthTransform()` on the `date` column:

- Keeps partition counts manageable
- Supports fast month-range scans for reliability analytics
- Matches the dataset’s “daily snapshots” structure nicely

### 2) Schema drift tolerance (SMART fields evolve over time)
Backblaze adds/removes SMART columns across years. This pipeline:
- Drops all-null columns (avoids `null` typed columns in some readers)
- Forces any `smart_*` column to `int64`
- Detects schema changes and applies `update_schema().union_by_name(...)`
- Keeps ingestion running without manual intervention

### 3) Repeatable + append-friendly runs
If a table already exists, the pipeline:
- Finds the latest month in current partitions
- Starts from the next month automatically
- Appends data until it reaches a ZIP that doesn’t exist (then exits cleanly)

### 4) Reliability
- Retries Iceberg append with exponential backoff (default: 8 tries)
- Configurable connect/request timeouts
- Logs run-level table stats (records, files, size)

---

## Output table

Default identifier:
- Namespace: `default`
- Table: `drivestats`

Default storage layout in your bucket:
- `/<table-name>/metadata/....metadata.json`
- `/<table-name>/data/...parquet`

### Core columns (example)
- `date` (date)
- `serial_number`, `model`, `capacity_bytes`, `failure`, ...
- `smart_*` columns (all normalized to int64)

> Columns vary across years; the pipeline automatically evolves the schema as needed.

---

## Requirements

- Python 3.10+ recommended
- An S3-compatible bucket (Backblaze B2, MinIO, etc.)
- Credentials that can write to the bucket

Python deps (typical):
- `pyarrow`
- `pyiceberg`
- `requests`
- `python-dotenv`

---

## Configuration

Copy the template and set environment variables:

```bash
cp .env.template .env
```

In `.env`:

```bash
AWS_ACCESS_KEY_ID=...
AWS_SECRET_ACCESS_KEY=...
AWS_ENDPOINT_URL=https://s3.<region>.backblazeb2.com
```

> The endpoint must be the S3-compatible endpoint for your object store.

---

## Usage

### Help

```bash
python drivestats2iceberg.py --help
```

### Create the Iceberg table from scratch

```bash
python drivestats2iceberg.py <bucket-name> [namespace] [table-name]
```

Example:

```bash
python drivestats2iceberg.py metadaddy-drivestats default drivestats
```

### Append new data to an existing table

Run the same command again — it will automatically resume from the month after the latest partition present:

```bash
python drivestats2iceberg.py metadaddy-drivestats default drivestats
```

### Start from a specific quarter/year

```bash
python drivestats2iceberg.py <bucket-name> [namespace] [table-name] <quarter> <year>
```

Example:

```bash
python drivestats2iceberg.py metadaddy-drivestats default drivestats 1 2016
```

### Check-only mode (no writes)

```bash
python drivestats2iceberg.py --check-only <bucket-name> [namespace] [table-name]
```

---

## What you’ll see in logs

Typical run highlights:
- “Found table … current metadata location …”
- “Latest month in data is …”
- “Schema Change!” when new SMART columns appear
- “Writing X rows for MM/YYYY …”
- Final table stats: total rows, file count, size

If the pipeline reaches a quarter/year that Backblaze hasn’t published yet:
- It logs “No data at <url> - exiting”
- Then prints final table stats and exits with code 0

---

## Automated checks and tests

This repo includes lightweight tests for core time/partition logic and input validation.

Run unit tests:

```bash
python -m unittest -v
```

Recommended test coverage areas:
- `TimestampMonth` arithmetic and bounds (already included)
- CSV filename parsing edge cases
- Schema normalization (e.g., `smart_*` types)
- “Resume-from-latest-month” logic (integration-style test)

---

## Performance notes

- Writes are accumulated **month-by-month** (daily snapshots concatenated), reducing tiny-file churn.
- `pyarrow` is used end-to-end for efficient columnar reads and type casting.
- Partitioning by month keeps scan sizes reasonable for reliability analytics.

A representative full ingestion can reach:
- **500M+ rows** and **~19–20 GB** of Parquet data (varies by dataset coverage and storage settings).

---

## Troubleshooting

**1) Auth / permissions**
- Ensure keys allow listing + reading + writing objects in the destination bucket.

**2) Endpoint issues**
- Confirm `AWS_ENDPOINT_URL` matches your provider (Backblaze B2 S3 endpoint format is region-specific).

**3) Schema-related errors**
- If a column appears with unexpected types, check the normalization rules in `get_column_type()` and casting logic.

**4) Slow downloads**
- Backblaze ZIPs are large; network speed matters. You can start from a later `quarter/year` if needed.

---

## Roadmap (nice-to-haves)

- Optional “small-file compaction” step
- Add a catalog-backed mode (Glue/Hive/Nessie) instead of in-memory catalog
- Add structured metrics export (JSON) for CI runs
- Containerize with a minimal Docker image

---

## Credits / Data source

- Dataset: Backblaze Hard Drive Data (Drive Stats)  
- Pipeline reads ZIPs from Backblaze’s public file host.

