# DataFlowX — Distributed Data Processing Platform

> An event-driven, horizontally-scalable platform for ingesting, validating, transforming, indexing, and querying large datasets across a pool of distributed worker nodes.

![Status](https://img.shields.io/badge/status-in%20development-yellow)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-event%20streaming-231F20)
![Docker](https://img.shields.io/badge/Docker-containerized-2496ED)
![License](https://img.shields.io/badge/license-MIT-green)

---

## 📖 Overview

Organizations receive **millions of records daily** from many sources — CSV files, JSON payloads, REST APIs, IoT streams, and logs. Processing them one-by-one (sequentially) is slow, fragile, and doesn't scale.

**DataFlowX** solves this with an **event-driven microservice architecture**. A lightweight API accepts data and immediately hands each job to a **Kafka** queue. A pool of independent **worker** containers then processes those jobs in parallel — validating, cleaning, transforming, and storing the data — while the system tracks progress, retries failures, and streams live metrics to a monitoring dashboard.

Add more workers and you process faster. Kill a worker mid-job and Kafka reassigns its work to a survivor. Nothing is lost, and the API never blocks.

---

## 🧠 How the magic works

The heart of DataFlowX is the **Producer–Consumer pattern**:

- **The Producer** (FastAPI) receives a dataset, writes a metadata record to PostgreSQL, drops a *job ticket* onto a Kafka topic, and instantly responds to the user. It does **zero** heavy lifting.
- **Kafka** is the durable manager in the middle. It holds job tickets and hands them out to workers, guaranteeing each job is delivered and re-delivered if a worker dies.
- **The Consumers** (worker containers) pull tickets, do the actual processing, report progress to Redis, and persist results to PostgreSQL.

> **Key scaling insight:** Kafka distributes work by **partitions** (sub-divisions of a topic). A topic with 10 partitions supports up to **10 workers processing in parallel**. An 11th worker sits idle as a hot standby until an active worker crashes — then it takes over instantly. This is what makes the platform both *scalable* and *fault-tolerant*.

---

## 🏗️ Architecture

```
                    Upload Dataset
                          │
                          ▼
                 API Gateway (FastAPI)  ◄── the Producer
                          │
             Metadata stored in PostgreSQL
                          │
                          ▼
                  Kafka Job Queue  (topic: raw-data-jobs)
                          │
        ┌─────────────────┴─────────────────┐
        ▼                 ▼                 ▼
   Worker 1          Worker 2          Worker 3   ◄── the Consumers
        │                 │                 │
        └────────────┬────┴───────┬─────────┘
                     ▼
          Data Validation Service   (Pydantic)
                     │
                     ▼
        Transformation & Cleaning
                     │
                     ▼
        Redis Cache + PostgreSQL   (progress + results)
                     │
                     ▼
              Search / Analytics API
                     │
                     ▼
          Dashboard (React + Charts) + Grafana
```

**Fault tolerance:** if a worker crashes mid-job → Kafka redistributes its partitions → the job is retried → after N failed retries the message is pushed to a **Dead Letter Queue** (a separate Kafka topic) so the main pipeline never gets blocked.

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| API / Gateway | **Python 3.11+**, **FastAPI**, Uvicorn |
| Message Broker | **Apache Kafka** |
| Databases | **PostgreSQL** (metadata, jobs, processed data), **Redis** (cache + live progress) |
| Data Validation | **Pydantic**, **Pandas** |
| Real-time | **WebSockets** |
| Monitoring | **Prometheus**, **Grafana** |
| Frontend | **React** + charting library |
| Containerization | **Docker**, **Docker Compose** |
| CI/CD | **GitHub Actions** |
| Cloud | **AWS** (EC2, S3) |

---

## ✨ Features

- **Data Ingestion** — CSV upload, JSON upload, REST API ingestion, batch processing
- **Distributed Processing** — worker pool, parallel execution, dynamic task allocation, horizontal scaling
- **Queue Management** — Kafka queues, retry mechanism, Dead Letter Queue, priority queues
- **Validation** — schema validation, duplicate detection, missing-field handling, type validation
- **Transformation** — normalization, cleaning, aggregation, feature extraction
- **Storage** — Redis (cache + temporary state), PostgreSQL (processed datasets, metadata, job history)
- **Monitoring** — real-time dashboard: queue length, active workers, failed jobs, retry count, processing speed, throughput, CPU usage
- **Search API** — query processed datasets with pagination, filtering, sorting, and full-text search
- **Fault Tolerance** — automatic job redistribution, retries, and Dead Letter Queue
- **Scalability** — add worker containers without changing application logic

---

## 📂 Project Structure

> Built incrementally following the roadmap below. This is the target layout.

```
DataFlowX/
├── docker-compose.yml          # Local infrastructure: Postgres, Redis, Kafka
├── .env.example                # Environment variable template
├── api/                        # FastAPI gateway (the Producer)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py             # App entrypoint
│       ├── config.py           # Settings
│       ├── database.py         # DB engine + session
│       ├── models.py           # SQLAlchemy models (Dataset, Job)
│       ├── schemas.py          # Pydantic schemas
│       ├── kafka_producer.py   # Publishes jobs to Kafka
│       └── routers/            # /upload, /search, /ws endpoints
├── worker/                     # Kafka consumers (the Consumers)
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── consumer.py         # Main Kafka consumer loop
│       ├── validation.py       # Pydantic-based validation
│       ├── transform.py        # Cleaning / transformation
│       └── retry.py            # Retry + Dead Letter Queue logic
├── dashboard/                  # React monitoring UI
├── monitoring/                 # prometheus.yml + Grafana dashboards
└── .github/workflows/          # CI/CD pipelines
```

---

## 🚀 Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (running)
- [Node.js LTS](https://nodejs.org/) (for the dashboard)
- Python 3.11+ (optional — for running services outside Docker)

### Run locally

```bash
# 1. Clone the repo
git clone https://github.com/<your-username>/DataFlowX.git
cd DataFlowX

# 2. Copy environment template
cp .env.example .env

# 3. Start the infrastructure (Postgres, Redis, Kafka) + services
docker compose up -d

# 4. Check everything is healthy
docker compose ps
```

The API will be available at **http://localhost:8000** and interactive docs at **http://localhost:8000/docs**.

### Scale the worker pool

```bash
# Run 5 worker containers in parallel
docker compose up -d --scale worker=5
```

---

## 🗺️ Roadmap

Built in strict sequence — each layer is proven before the next begins.

- [ ] **1. Local Orchestration** — `docker-compose.yml` with PostgreSQL, Redis, and Kafka talking on a shared network
- [ ] **2. Database & Core Models** — FastAPI skeleton, SQLAlchemy models for `Dataset` and `Job`
- [ ] **3. API Gateway (Producer)** — `/upload/csv`, `/upload/json` endpoints that store files, create records, and publish to Kafka
- [ ] **4. Worker Pool (Consumers)** — separate worker script consuming Kafka, validating with Pydantic, writing to Postgres in chunks
- [ ] **5. State & Fault Tolerance** — Redis progress tracking, retry loop, Dead Letter Queue
- [ ] **6. Observability & Real-Time UI** — WebSockets progress stream, Prometheus metrics, Grafana + React dashboard
- [ ] **7. Deployment & Scaling** — Dockerized images, GitHub Actions CI/CD, deploy to AWS EC2, scale to 10+ workers

---

## 🧩 Engineering Concepts Demonstrated

Distributed Systems · Event-Driven Architecture · Producer–Consumer Pattern · Worker Pool · Task Scheduling · Retry Strategy · Dead Letter Queue · Caching · Horizontal Scaling · Fault Tolerance · Load Balancing · REST APIs · Database Indexing

---

## 📄 License

Released under the [MIT License](LICENSE).
