# Mauritanian Ligue 1 — Soccer Analytics Pipeline

**Mini-Project | Big Data — ESP 2025–2026**  
Spark Streaming and Machine Learning on Mauritanian Soccer Results

---

## Project Overview

A full end-to-end data pipeline for Mauritanian Ligue 1 match results, combining:

- **Batch processing** with Apache Spark (historical data 2007–2024)
- **Web scraping** of the current 2024-25 season from RSSSF
- **Real-time simulation** via a Kafka producer
- **Spark Structured Streaming** with windowed aggregations
- **Machine Learning** with Spark MLlib (Random Forest classifier)

---

## Repository Structure

```
mini-project-spark-football/
├── README.md
├── Dockerfile
├── docker-compose.yml
├── data/
│   ├── rim_championnat_results_2007-2025.csv   # Historical dataset (2,744 matches)
│   └── scraped_2024_25.csv                     # Scraped 2024-25 season (267 matches)
├── notebooks/
│   ├── prepare_data.ipynb                      # Parts 1 & 2: cleaning + scraping
│   └── train_model.ipynb                       # Part 5: ML model training & evaluation
├── src/
│   ├── producer.py                             # Kafka producer (Part 3)
│   └── stream_job.py                           # Spark Structured Streaming (Part 4)
├── outputs/
│   ├── prepared/                               # Parquet outputs from prepare_data
│   ├── streaming/                              # Parquet outputs from stream_job
│   └── models/                                 # Saved ML model
├── checkpoints/                                # Spark Streaming checkpoints
└── report.pdf
```

---

## Scraping Source

| Field | Detail |
|-------|--------|
| **Website** | [RSSSF — Mauritania 2025](https://www.rsssf.org/tablesm/maur2025.html) |
| **Why RSSSF?** | Serves plain static HTML — scrapeable with `requests` + `BeautifulSoup`. Dynamic sites (Soccerway, Flashscore) require a headless browser. |
| **Approach** | Regex parsing of round headers, date tags `[Mon DD]`, and score lines `Team A  1-0  Team B` |
| **Matches collected** | 267 matches from Season 2024-25 |

---

## Quick Start

### Prerequisites

- Docker and Docker Compose installed
- At least 4 GB of RAM available for the containers

### 1. Start the infrastructure

```bash
docker-compose up -d
```

This starts three services:

| Service | URL | Description |
|---------|-----|-------------|
| Jupyter | http://localhost:8888 | Token: `soccer2025` |
| Kafka UI | http://localhost:8090 | Monitor topics and messages |
| Kafka Broker | localhost:9094 | External access |

### 2. Run the notebooks (inside Jupyter)

Open `http://localhost:8888` with token `soccer2025`, then in order:

```
notebooks/prepare_data.ipynb   →  Run All
notebooks/train_model.ipynb    →  Run All
```

### 3. Start the Kafka producer

Open a terminal inside the Jupyter container:

```bash
docker exec -it jupyter bash
cd /home/jovyan/work
python src/producer.py
```

The producer reads `outputs/prepared/matches_combined` and sends one match per second to the `soccer-matches` Kafka topic.

### 4. Start the streaming job

In a second terminal (while the producer is running):

```bash
docker exec -it jupyter bash
cd /home/jovyan/work
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  src/stream_job.py
```

Streaming results are written to `outputs/streaming/` in Parquet format.  
Checkpoints are stored in `checkpoints/`.

---

## Dataset Description

### Historical Dataset (`rim_championnat_results_2007-2025.csv`)

| Column | Type | Description |
|--------|------|-------------|
| `season` | string | Season label (e.g. `Championnat D1 2007/2008`) |
| `date` | string | Match date in `dd.MM.yyyy` format |
| `home_team` | string | Home team name |
| `away_team` | string | Away team name |
| `home_goals` | integer | Goals scored by home team |
| `away_goals` | integer | Goals scored by away team |

### Derived Columns (added in `prepare_data.ipynb`)

| Column | Description |
|--------|-------------|
| `total_goals` | `home_goals + away_goals` |
| `goal_difference` | `home_goals - away_goals` |
| `result` | `home_win`, `draw`, or `away_win` |
| `match_year` | Year extracted from `date` |

---

## Machine Learning Model

- **Algorithm:** Random Forest Classifier (200 trees, max depth 6)
- **Task:** Multi-class classification — predict match outcome
- **Training set:** 2,504 matches (seasons 2007–2024)
- **Test set:** 507 matches (2024-25 season, scraped from RSSSF)
- **Features:** 19 statistical features (win rates, average goals, recent form, head-to-head)
- **Accuracy:** 42.4%
- **F1-score:** 0.373

---

## Streaming Aggregations

The `stream_job.py` computes in real time:

- Total goals per team (tumbling window)
- Home wins / away wins / draws count
- High-scoring match detection (total\_goals > 3)
- Points table updated per micro-batch

Windowing uses a **5-minute tumbling window** with a **10-minute watermark** on the event timestamp.

---

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address |
| `DATA_DIR` | `/home/jovyan/work/data` | Input data directory |
| `OUTPUTS_DIR` | `/home/jovyan/work/outputs` | Output directory |
| `SPARK_MASTER` | `local[*]` | Spark master URL |

---

## Dependencies

Core libraries (installed via `Dockerfile`):

```
pyspark==3.5.3
kafka-python
requests
beautifulsoup4
pandas
```

Base image: `quay.io/jupyter/pyspark-notebook:spark-3.5.3`

---

## Notes

- The Kafka broker runs in **KRaft mode** (no Zookeeper required).
- Parquet output uses **Snappy compression** by default.
- `spark.sql.shuffle.partitions` is set to `4` to avoid over-partitioning on a local machine.
- The ML model is saved to `outputs/models/random_forest_final` and can be reloaded with `PipelineModel.load(path)`.
