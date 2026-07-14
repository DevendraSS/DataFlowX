# DataFlowX — Distributed Data Processing Platform

> An event-driven, horizontally-scalable platform for ingesting, validating, transforming, indexing, and querying large datasets across a pool of distributed worker nodes.

![Status](https://img.shields.io/badge/status-in%20development-yellow)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-async-009688)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-event%20streaming-231F20)
![Docker](https://img.shields.io/badge/Docker-containerized-2496ED)
![License](https://img.shields.io/badge/license-MIT-green)

![DataFlowX monitoring dashboard](docs/dashboard.png)

---

## ⭐ Start Here — Run it in 3 steps

> New to the project? This is all you need. DataFlowX runs entirely on your own computer inside Docker — once it's on, you use it like a normal website in your browser.

**The mental model — three things, always in this order:** ① Docker engine → ② the app → ③ your browser.

**1. Start the engine.** Open **Docker Desktop** and wait until the whale 🐳 icon appears in your menu bar.

**2. Turn the app on.** In a Terminal:

```bash
cd /Users/devendra/Downloads/DataFlowX   # the project folder
make up                                  # starts all 9 services (~30s)
```

**3. Open the app.** Go to 👉 **http://localhost:3001**, click **Upload CSV / JSON**, and pick `samples/sample.csv`. Watch the tiles and tables update live. 🎉

**Turn it off** with `make down` (your data is kept). The only commands you need:

| I want to… | Command |
|---|---|
| Turn it **on** | `make up` |
| Turn it **off** | `make down` |
| Check it's on (all say "Up") | `make ps` |

> 💡 **If http://localhost:3001 doesn't load**, it's almost always because Docker Desktop isn't running — check for the whale 🐳 in your menu bar.
>
> 📘 For the full walkthrough, features, and troubleshooting, see the **[Runbook PDF](docs/DataFlowX-Runbook.pdf)**.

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

Once up, these are available:

| Service | URL | Notes |
|---|---|---|
| **Monitoring Dashboard** (React) | http://localhost:3001 | Live tiles, throughput, status, workers |
| **API + Swagger docs** | http://localhost:8000/docs | Upload & query datasets |
| **Grafana** | http://localhost:3000 | login `admin` / `admin` |
| **Prometheus** | http://localhost:9090 | Raw metrics & queries |
| **Kafka UI** | http://localhost:8080 | Browse topics & messages |

### Scale the worker pool

```bash
# Run 5 worker containers in parallel
docker compose up -d --scale worker=5
```

---

## 🗺️ Roadmap

Built in strict sequence — each layer is proven before the next begins.

- [x] **1. Local Orchestration** — `docker-compose.yml` with PostgreSQL, Redis, and Kafka (KRaft) + Kafka UI, all healthy on a shared network
- [x] **2. Database & Core Models** — FastAPI skeleton, SQLAlchemy models for `Dataset`, `Job`, and `ProcessedRecord`
- [x] **3. API Gateway (Producer)** — `/upload/csv`, `/upload/json` endpoints that store files, create records, and publish to Kafka
- [x] **4. Worker Pool (Consumers)** — separate worker service consuming Kafka, validating + transforming, writing to Postgres in chunks
- [x] **5. State & Fault Tolerance** — Redis progress tracking, retry loop, Dead Letter Queue *(verified end-to-end)*
- [x] **6. Observability & Real-Time UI** — WebSocket live stats, `/metrics` for Prometheus, provisioned Grafana dashboard, and a React monitoring dashboard *(verified end-to-end)*
- [ ] **7. Deployment & Scaling** — Dockerized images, GitHub Actions CI/CD, deploy to AWS EC2, scale to 10+ workers

---

## 🧩 Engineering Concepts Demonstrated

Distributed Systems · Event-Driven Architecture · Producer–Consumer Pattern · Worker Pool · Task Scheduling · Retry Strategy · Dead Letter Queue · Caching · Horizontal Scaling · Fault Tolerance · Load Balancing · REST APIs · Database Indexing

---

## 📄 License

Released under the [MIT License](LICENSE).
