# Real-Time Orders Analytics Pipeline

This project explores what a **real streaming data pipeline** feels like end-to-end.  
Instead of writing CSVs or pretending batch is streaming, this setup uses **Kafka + Spark Structured Streaming + Iceberg + DuckDB + FastAPI + Grafana** to model a practical data flow similar to what you’d find in production.

The goal here isn’t to build fancy dashboards.  
The goal is **reliable data engineering**: ingestion → processing → storage → analytics → API → visualization.

![Dashboard Screenshot](./screenshots/dashboard.png)

## What this project tries to mimic

- A real application sending events to Kafka (custom Python producer)
- **Streaming ETL** using Spark Structured Streaming
- **Exactly-once style writes** using checkpoints
- **Lakehouse-style storage** using Parquet
- An **analytics layer** powered by DuckDB querying files directly
- A **REST API** exposing metrics (FastAPI)
- A dashboard that reads from **API instead of DBs** (Grafana)

This is a miniature but realistic pipeline.




## Example Kafka Event

```json
{
  "order_id": "9f2e7a",
  "customer_id": "52",
  "timestamp": "2025-01-05T14:22:11Z",
  "quantity": 2,
  "price_per_unit": 15.99
}
```

---

## Architecture Overview

```text
  Python Producer → Kafka → Spark Streaming → Parquet → DuckDB SQL → FastAPI → Grafana
```

```text
                   ┌──────────────────┐
                   │ Custom Producer  │
                   │   (Python)       │
                   └────────┬─────────┘
                            │ JSON Events
                            ▼
                   ┌──────────────────┐
                   │   Kafka Topic    │
                   │  (order_lines)   │
                   └────────┬─────────┘
                            │ Streaming Data
                            ▼
        ┌──────────────────────────────────────────┐
        │          Spark Structured Streaming       │
        │ - Reads JSON from Kafka                   │
        │ - Applies schema                          │
        │ - Writes Parquet incrementally            │
        │ - Uses checkpoints to avoid duplicates    │
        └─────────────┬──────────────┬─────────────┘
                      │              │
                      ▼              ▼
           ┌─────────────────┐   ┌─────────────────┐
           │   Parquet Data  │   │  Checkpoints     │
           └────────┬────────┘   └─────────────────┘
                    │ SQL on files
                    ▼
               ┌────────────┐
               │   DuckDB   │
               └──────┬─────┘
                      │ REST API
                      ▼
               ┌──────────────────┐
               │      Grafana      │
               └──────────────────┘
```

---

## Project Structure

```text
ecommerce-pipeline/
├── docker-compose.yml                     # Kafka, Zookeeper, Grafana setup
│
├── producer/                               # Event generation layer
│   ├── app.py                              # Pushes JSON orders to Kafka
│   ├── config.py                           # Broker address, topic names
│   ├── Dockerfile
│   └── requirements.txt
│
├── spark/                                  # Streaming ETL layer
│   ├── sparkToIceberg.py                   # Kafka → Parquet with checkpoints
│   ├── schemas/                            # Optional event structure
│   ├── spark-jars/
│   │   └── iceberg-spark-runtime-3.4_2.12-1.4.3.jar
│   ├── checkpoints/
│   │   └── order_lines/                    # Spark state / offsets
│   └── warehouse/                          # Lakehouse storage
│       └── order_lines/
│           ├── data/                       # Incremental Parquet output
│           └── metadata/                   # Table metadata
│
├── duckdb-api/                             # Analytics + API layer
│   ├── app.py                              # FastAPI metrics endpoints
│   ├── Dockerfile
│   └── requirements.txt
│
└── grafana/                                # Visualization layer
    ├── provisioning/
       ├── dashboards/                     # Exported dashboards
       └── datasources/
           └── datasource.yml              # Infinity JSON datasource
                        
```



## Example API Output (FastAPI → Grafana)

```json
[
  { "time": "2025-01-05T13:00:00Z", "orders": 47, "revenue": 726.50 },
  { "time": "2025-01-05T14:00:00Z", "orders": 51, "revenue": 802.17 }
]
```



## How to Run the Pipeline

### 1) Start Kafka + Grafana
```bash
docker-compose up -d
```

### 2) Open Grafana
http://localhost:3000  
Login → `admin / admin`

###  To Stop Everything

```bash
docker-compose down
```

---

##  Troubleshooting

| Issue | Solution |
|-------|----------|
| Spark rewrites old data | Remove `spark/checkpoints/order_lines/` before restarting |
| Dashboard shows empty data | Set Infinity `Root Selector = $` |
| Duplicate rows in Parquet | You restarted Spark **without cleaning checkpoints** |
| Kafka topic missing | Create it manually or enable auto topic creation |
| Grafana errors parsing JSON | Ensure FastAPI endpoint returns a **list**, not `{}` |





## Lessons Learned

- Checkpointing is **non-negotiable** in Spark Streaming
- DuckDB is a an amazing tool for SQL on raw Parquet
- Dashboards should read from **APIs**, not directly from storage
- Schema evolution can break pipelines instantly 



## 🛠️ Potential Next Improvements

- Multiple topics
- Text to Sql (AI function) 
- Schema Registry (Avro/Protobuf)
- Dead-letter queue for bad events
- Airflow/Prefect orchestration
- Data quality checks (Great Expectations)
- Prometheus monitoring for Spark


