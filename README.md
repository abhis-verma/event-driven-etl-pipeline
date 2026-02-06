# 🚀 Event-Driven ETL Pipeline (Airflow + PySpark)

![Docker](https://img.shields.io/badge/Container-Docker-blue?style=flat&logo=docker)
![Airflow](https://img.shields.io/badge/Orchestration-Apache%20Airflow-FEC609?style=flat&logo=apacheairflow)
![Spark](https://img.shields.io/badge/Compute-PySpark-E25A1C?style=flat&logo=apachespark)
![Python](https://img.shields.io/badge/Language-Python-3776AB?style=flat&logo=python)

## 📖 Overview
This repository demonstrates a **production-grade, event-driven data pipeline**. Instead of relying on fixed time-based schedules (Cron), this system uses **Airflow Sensors** to reactively trigger processing jobs the moment data arrives.

It handles the ingestion of raw CSVs, performs scalable transformations using **PySpark**, and outputs optimized **Parquet files** for downstream analytics.

## 🏗️ Architecture
![Architecture Diagram](architecture_diagram.png)

*The pipeline triggers automatically when a CSV lands in the source directory. Docker containers handle the orchestration and compute layers separately.*

## 🛠️ Tech Stack
- **Orchestration:** Apache Airflow (FileSensor)
- **Processing:** PySpark (Docker Cluster)
- **Containerization:** Docker & Docker Compose
- **Format:** CSV to Parquet

## 🚀 How to Run
1. Clone the repo.
2. Run `docker-compose up -d`.
3. Drop a file in `data/raw/` and watch the magic happen!