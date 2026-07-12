# EventStream: Local Real-Time Event Pipeline with Kafka, PySpark & DynamoDB

A hands-on, local event-streaming reference implementation. Synthetic events are produced to **Apache Kafka**, processed by **PySpark Structured Streaming** inside Jupyter, persisted to **DynamoDB Local**, and visualized in a **Streamlit** aggregated-metrics dashboard — all orchestrated with **Docker Compose**.

## Architecture

```mermaid
flowchart LR
    P["Producer<br/>(synthetic events)"] -->|JSON events| K["Apache Kafka<br/>(KRaft, topic: events)"]
    K -->|readStream| S["Jupyter + PySpark<br/>Structured Streaming"]
    S -->|foreachBatch + boto3| D[("DynamoDB Local<br/>table: events")]
    IT["init-table"] -.->|creates table| D
    D -->|browse| A["dynamodb-admin UI<br/>:8001"]
    D -->|scan + aggregate| DB["Streamlit dashboard<br/>:8501"]

    classDef store fill:#f5f5f5,stroke:#555,color:#000;
    class D store;
```

## Getting started

A quick path to see the whole pipeline end-to-end. For a more detailed, manual tour, see the [Step-by-step walkthrough](#step-by-step-walkthrough-manual-for-learning) below.

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) or Docker Engine + Docker Compose v2
- ~4 GB of RAM available for containers
- The notebook is easiest to run through a browser; no AWS account is needed.

### One-command run

```bash
cd kafka-to-dynamodb
docker compose up --build -d
```

Then open these in your browser:

- **Jupyter** (run the streaming job) → http://localhost:8888
- **dynamodb-admin** (verify rows) → http://localhost:8001
- **Streamlit dashboard** (aggregated metrics) → http://localhost:8501

### Generate events

```bash
docker compose run --rm producer
```

This sends 10 synthetic events to Kafka. Open the Jupyter notebook, run all cells, then click **Refresh data** in the dashboard to see the charts update.

### Stop everything

```bash
docker compose down
```

## Step-by-step walkthrough (manual, for learning)

Run each stage yourself so you can see data flow at every hop. Run all commands from the project directory.

### Step 1 — Start the infrastructure (no producer yet)

This starts Kafka, DynamoDB Local, dynamodb-admin, the one-shot table creator, and Jupyter. The `producer` is behind a `manual` profile, so it does **not** start here.

```bash
docker compose up --build -d
docker compose ps
```

Wait until `kafka` shows `healthy` and `init-table` has exited `0`.

### Step 2 — Verify Kafka is up and the topic exists

Open a shell into the Kafka container and list topics:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --list
```

Create the `events` topic explicitly (optional — auto-create is on):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9094 --create --topic events --if-not-exists
```

### Step 3 — Produce events manually

**Option A — type raw JSON by hand** into the topic with Kafka's console producer:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9094 --topic events
```

Then paste one JSON object per line (press Enter after each), e.g.:

```json
{"event_id":"evt-1","user_id":"user_1","action":"click","value":12.5,"ts":"2026-07-12T08:00:00+00:00"}
{"event_id":"evt-2","user_id":"user_2","action":"purchase","value":99.0,"ts":"2026-07-12T08:00:05+00:00"}
```

Press `Ctrl+C` to exit.

**Option B — use the Python producer** to send a bounded batch (10 events by default via `EVENT_COUNT`):

```bash
docker compose run --rm producer
```

Send a different count or run forever:

```bash
docker compose run --rm -e EVENT_COUNT=25 producer     # 25 events then exit
docker compose run --rm -e EVENT_COUNT=0 producer      # infinite (Ctrl+C to stop)
```

### Step 4 — Verify messages are flowing in Kafka

In a separate terminal, read the topic from the beginning with the console consumer:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9094 --topic events --from-beginning
```

You should see the JSON events you produced. Check the offset/count too:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9094 --topic events
```

Press `Ctrl+C` to stop the consumer.

### Step 5 — Let Spark consume and write to DynamoDB

1. Open Jupyter at http://localhost:8888 (token disabled).
2. Open `work/stream_job.ipynb`.
3. Run the cells top to bottom. Observe:
   - the config + `ensure_table()` cells,
   - the `readStream` cell (Kafka source) and printed schema,
   - the `write_to_dynamodb` `foreachBatch` function,
   - the final `writeStream` cell — it prints `batch N: wrote M events` for each micro-batch it pulls from Kafka.

Because the stream reads `startingOffsets=earliest`, it will pick up everything you produced in Step 3.

### Step 6 — Verify rows landed in DynamoDB

- **UI**: open dynamodb-admin at http://localhost:8001 and open the `events` table.
- **Notebook**: interrupt the streaming cell, then run the last "Verify" cell to scan a few rows.
- **CLI** (from your host, if you have the AWS CLI):

```bash
aws dynamodb scan --table-name events --endpoint-url http://localhost:8000 --region us-east-1
```

### Step 7 — View the analytics dashboard

Open the Streamlit dashboard at http://localhost:8501 to see aggregated metrics (KPIs, event counts per action, events over time, value per action). Click **Refresh data** to re-scan DynamoDB after producing more events.

### Tear down

```bash
docker compose down
```

> Tip: use `docker compose logs -f kafka` (or `jupyter`, `init-table`) to watch any service's logs while you experiment.

## Services

| Service | Port | Purpose |
|---|---|---|
| `kafka` | 9092 (host) / 9094 (internal) | Single-node Kafka broker in KRaft mode |
| `dynamodb-local` | 8000 | Offline DynamoDB emulator |
| `dynamodb-admin` | 8001 | Web UI to inspect DynamoDB tables |
| `init-table` | – | One-shot job that creates the `events` table |
| `producer` | – | On-demand synthetic event generator (profile `manual`, not auto-started) |
| `jupyter` | 8888 | PySpark Structured Streaming notebook |
| `dashboard` | 8501 | Streamlit aggregated-metrics dashboard |

## Component explanations

### Docker Compose
The orchestrator. A single `docker-compose.yml` defines all services, their networking, ports, environment variables, and startup order. One `docker compose up` builds/pulls images and starts the whole pipeline; `docker compose down` tears it down. Services talk to each other by service name over an internal Docker network.

### Apache Kafka (broker)
The distributed event-streaming platform / message bus at the center of the pipeline. Producers publish messages to a named **topic** (`events`); consumers subscribe and read them. Kafka **decouples** the producer from the Spark consumer, **buffers/retains** events on disk, and supports **replay** via offsets. Runs as a single-broker container — no manual install.

- **Topic**: a named, append-only log of messages (`events`).
- **Partition**: the unit of parallelism/ordering within a topic.
- **Offset**: a consumer's position in the log, enabling replay and recovery.

### KRaft (Kafka Raft metadata mode)
Kafka's built-in consensus mechanism that **replaces ZooKeeper**. Kafka manages its own metadata (topics, partitions, broker membership, controller election) internally via the Raft protocol. This means one fewer container and simpler, faster startup — ideal for a local single-node demo. It is the production default since Kafka 3.3+ (ZooKeeper removed in 4.0). Practically: one `kafka` container, no `zookeeper`.

### Producer (`producer/producer.py`)
A small Python container that generates synthetic events. It connects to Kafka via `kafka-python` and, in a loop (~1/sec), builds a random JSON event (`event_id`, `user_id`, `action`, `value`, `ts`) and publishes it to the `events` topic. The data is fabricated in-code — no external data source needed.

### Jupyter + PySpark (the streaming consumer)
The processing engine, run interactively inside a Jupyter notebook (`jupyter/notebooks/stream_job.ipynb`). The notebook runs a **PySpark Structured Streaming** query that:

- **`readStream`** from Kafka topic `events`,
- parses each message's JSON into typed columns using a defined schema,
- uses **`foreachBatch`** to hand each micro-batch to a function that writes rows to DynamoDB via `boto3`.

Key ideas:

- **Structured Streaming**: treats the Kafka stream as an unbounded table processed in small **micro-batches**.
- **`foreachBatch`**: an escape hatch to write each micro-batch anywhere using arbitrary code — needed because Spark has **no native DynamoDB sink**.
- **spark-sql-kafka connector**: the jar that lets Spark read Kafka; baked into the image so it works offline.
- **Checkpointing**: a local dir (`work/_checkpoint`) where Spark stores progress/offsets so the query can recover after a restart.

### DynamoDB Local
The destination datastore — Amazon's official `amazon/dynamodb-local` container that emulates the DynamoDB API fully offline (no AWS account, no cost). The `events` table uses partition key `event_id`. Note: it ignores real capacity/throttling, so behavior differs slightly from cloud DynamoDB.

### boto3
The AWS SDK for Python. The Spark `foreachBatch` function uses `boto3` (pointed at `http://dynamodb-local:8000` with dummy credentials) and its `batch_writer()` to bulk-insert each micro-batch's rows into the DynamoDB table.

### dynamodb-admin
A lightweight web UI (http://localhost:8001) to browse the DynamoDB Local tables and confirm rows are landing — the easiest way to verify the pipeline end-to-end.

### Streamlit dashboard (`dashboard/app.py`)
A Python web app (http://localhost:8501) that `scan`s the entire `events` table via boto3, loads it into a pandas DataFrame, and renders **aggregated metrics**: KPI tiles (total events, unique users, total/avg value), event count per action, events over time (per minute), and value per action. Refresh is **manual** — click **Refresh data** (which clears the cache and re-scans). `value` is cast from string to numeric for aggregation. `scan` reads the whole table, which is fine for this local demo but not scale-efficient.

### `init/create_table.py`
A bootstrap script (run by the `init-table` container at startup) that creates the `events` table in DynamoDB Local if it doesn't already exist, so the Spark writer has a target. The notebook also calls an equivalent `ensure_table()` as a safety net.

## Data flow (end to end)

1. `producer.py` emits a synthetic JSON event to Kafka topic `events` every second.
2. Kafka retains the event in the topic log.
3. The Jupyter notebook's PySpark stream reads new events in micro-batches.
4. Each micro-batch is parsed and written to DynamoDB Local via `foreachBatch` + boto3.
5. Verify the rows in dynamodb-admin (or via the notebook's scan cell).
6. The Streamlit dashboard (`:8501`) scans DynamoDB and renders aggregated metrics on demand (click **Refresh data**).

## Event schema

```json
{
  "event_id": "a1b2c3d4-...",
  "user_id": "user_42",
  "action": "click",
  "value": 87.3,
  "ts": "2026-07-12T07:30:00+00:00"
}
```

## Project layout

```
kafka-to-dynamodb/
  docker-compose.yml
  producer/
    Dockerfile
    producer.py
    requirements.txt
  jupyter/
    Dockerfile
    requirements.txt
    notebooks/
      stream_job.ipynb
  init/
    Dockerfile
    create_table.py
    requirements.txt
  dashboard/
    Dockerfile
    app.py
    requirements.txt
  README.md
```

## Productionization roadmap

This project is a **local learning/reference implementation**. To productionize it, the following areas should be hardened.

### 1. Messaging (Kafka)
- Replace the single-node broker with a managed service (**MSK**, **Confluent Cloud**) or a self-hosted cluster with **≥3 brokers** and `replication.factor=3`.
- Add **TLS + SASL authentication** and topic ACLs.
- Use **Confluent Schema Registry** with **Avro/Protobuf** instead of raw JSON strings.

### 2. Stream processing (Spark)
- Move from the interactive Jupyter notebook to a **managed Spark job** (`spark-submit` on EMR, Databricks, or Kubernetes with Spark Operator).
- Use **distributed writes** in `foreachBatch` (per-partition `batch_writer`) instead of `collect()` on the driver.
- Store **checkpoints on durable storage** (S3/HDFS) instead of a local container directory.
- Make writes **idempotent** by keying on `event_id` and use `maxOffsetsPerTrigger` for backpressure.

### 3. Data store (DynamoDB)
- Use **real DynamoDB** with **auto-scaling**, **point-in-time recovery**, and **TTL** where applicable.
- Store `value` as a **Number** type, not a string.
- Design **partition keys** to avoid hot partitions; add **Global Secondary Indexes** for common query patterns.
- Use **DynamoDB Streams** if downstream consumers need change events.

### 4. Analytics and dashboard
- Do not run table `scan`s for analytics. Route the stream to a purpose-built analytics store (S3 + Athena, Redshift, Snowflake, BigQuery) or a relational warehouse.
- Replace Streamlit with an enterprise BI tool (**Grafana**, **Superset**, **QuickSight**) against the analytics store.

### 5. Reliability and operations
- Add a **dead-letter topic/table** for malformed or failed records.
- Add **metrics, logging, and alerting** for Kafka consumer lag, Spark streaming lag, and error rates.
- Implement **health checks, retry logic, and graceful shutdown**.

### 6. Security and platform
- Remove dummy credentials from `docker-compose.yml`; use **AWS Secrets Manager** or **HashiCorp Vault**.
- Use **IAM roles** with least privilege instead of static access keys.
- Enable **TLS everywhere** and isolate networks (VPCs/security groups).
- Manage infrastructure with **Terraform/CDK** and deploy via **CI/CD pipelines**.

## Notes / limitations

- The `foreachBatch` boto3 write runs on the driver in this MVP; for higher throughput, distribute writes across executors (partition-level `batch_writer`).
- `value` is stored as a string to avoid DynamoDB `Decimal` conversion friction; switch to `Decimal` if you need numeric queries.
- DynamoDB Local runs `-inMemory`, so data is cleared when the container stops. Remove that flag in `docker-compose.yml` to persist.
