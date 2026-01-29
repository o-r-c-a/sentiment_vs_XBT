# Crypto Sentiment Analysis & Price Correlation Pipeline

## Table of Contents

1. [Project Overview](https://www.google.com/search?q=%23project-overview)
2. [Architecture](https://www.google.com/search?q=%23architecture)
3. [Prerequisites](https://www.google.com/search?q=%23prerequisites)
4. [Installation & Setup](https://www.google.com/search?q=%23installation--setup)
5. [Usage](https://www.google.com/search?q=%23usage)
6. [Project Structure](https://www.google.com/search?q=%23project-structure)
7. [Methodology](https://www.google.com/search?q=%23methodology)
8. [Technologies](https://www.google.com/search?q=%23technologies)
9. [Results](https://www.google.com/search?q=%23results)

## Project Overview

Cryptocurrency markets are highly volatile and often driven by public sentiment. This project aims to quantify that sentiment by analyzing real-time Reddit discussions and correlating them with market price movements.

Key Research Questions:

* Does Reddit sentiment correlate with short-term cryptocurrency price changes?
* Do these effects differ between individual cryptocurrencies (e.g., Bitcoin vs. Altcoins)?
* Does Bitcoin sentiment influence the price movements of other cryptocurrencies (Cross-Coin Effects)?

### Limitations

Due to Reddit denying an API key for this project - Reddits RSS feed is being utilized to retrieve data for sentiment analysis.

However the amount of information that can be extracted fromt the RSS feed is very limited, especially compared to direct API calls.

## Prerequisites

* **Docker:** v20.10+
* **Docker Compose:** v1.29+
* **CoinGecko API Key:** You will need a demo API key (free) from CoinGecko to fetch price data.

## Installation & Setup

1. **Clone the Repository**
```bash
git clone <repository-url>
cd sentiment_vs_XBT

```


2. **Configure Environment Variables**
The project relies on environment variables for version control, secrets, and API keys. The repository contains a template file.
Create a `.env` file from the template:
```bash
cp .env.template .env

```


Open the `.env` file and configure the following:
* **API Keys:** processing requires a valid `COINGECKO_API` key.
* **Credentials:** Set secure passwords for `INFLUX_PASSWORD` and `GRAFANA_PASSWORD`.
* **Resources:** Adjust `ES_MEMORY` and `SPARK_WORKER_MEM` based on your host machine's available RAM.


3. **Build and Run Containers**
Build the custom images and start the services in detached mode:
```bash
docker-compose up -d --build

```


4. **Verify Services**
Ensure all containers are running:
```bash
docker-compose ps

```



## Usage

### Accessing the Interfaces

Once the Docker containers are running, you can access the various services via your browser:

* **Jupyter Lab (Analysis & Reporting):** `http://localhost:8888`
* **Token:** `resacera` (or as configured in `docker-compose.yml`)


* **Grafana (Dashboarding):** `http://localhost:3000`
* **Default Credentials:** `admin` / `pw` (or as configured in `.env`)
* Dashboards are pre-provisioned. Navigate to **Dashboards > Crypto Sentiment Dashboard**.


* **Spark Master UI:** `http://localhost:8080`

### Running the Analysis

The core analysis is performed within Jupyter Notebooks located in `src/`.

1. **Sentiment Processing (Streaming):**
Open `src/analysis/sentiment_processor.ipynb`. This notebook reads from Kafka, applies VADER sentiment analysis, and writes to Elasticsearch.
2. **Machine Learning Analysis (Batch):**
Open `src/analysis/analysis_ml.ipynb`. This notebook loads data from Elasticsearch and InfluxDB, performs feature engineering (lag features, aggregations), and trains Linear Regression models using Spark MLlib.

## Project Structure

```text
sentiment_vs_XBT/
├── .env.template             # Template for environment variables
├── docker-compose.yml
├── Dockerfile.*
├── overview.png              # Architecture diagram
├── grafana/                  # Grafana provisioning and dashboard JSON
│   ├── dashboards/
│   └── provisioning/
└── src/
    ├── requirements.txt      # Python dependencies
    ├── analysis/
    │   ├── sentiment_processor.ipynb  # Spark Structured Streaming pipeline
    │   └── analysis_ml.ipynb          # Feature engineering and ML modeling
    ├── producers/
    │   ├── coingecko_poller.py        # Polls price data to InfluxDB
    │   └── reddit_rss_producer.py     # Pushes Reddit posts to Kafka
    └── report/
        └── report.ipynb               # Final project report and abstract

```

## Methodology

### 1. Data Ingestion

* **Reddit:** A Python producer polls RSS feeds from 12 crypto-related subreddits (e.g., r/Bitcoin, r/CryptoCurrency) and publishes raw posts to the `reddit-stream` Kafka topic.
* **Prices:** A Python poller fetches USD prices for target coins (Bitcoin, Ethereum, Solana, Cardano, Ripple) via the CoinGecko API and writes directly to InfluxDB.

### 2. Stream Processing

Apache Spark is used to consume the Kafka stream. A User Defined Function (UDF) utilizing the `vaderSentiment` library calculates a compound sentiment score (-1 to 1) for every post title. This data is enriched with timestamps and ingested into Elasticsearch.

### 3. Machine Learning

The project utilizes Spark MLlib to model price changes. The analysis includes:

* **Feature Engineering:** Creating hourly aggregations of sentiment, post volume, and lagged features (t-1, t-3 hours).
* **Baseline Models:** Linear Regression models predicting 1-hour and 3-hour price changes.
* **Cross-Coin Analysis:** Evaluating if Bitcoin's past performance influences Altcoin price movements.

## Results

As detailed in `src/report/report.ipynb`, the analysis highlights the complexity of the crypto market. While the pipeline successfully processes data in real-time, the linear correlation between simple Reddit sentiment scores and hourly price action is weak. The results suggest that social media sentiment is highly noisy and that market volatility often decouples from immediate social sentiment. However, the project successfully demonstrates a robust Lambda architecture capable of handling the 5 Vs of Big Data (Volume, Velocity, Variety, Veracity, Value).

## Technologies

* **Language:** Python 3.9
* **Orchestration:** Docker, Docker Compose
* **Streaming/Bus:** Apache Kafka, Zookeeper
* **Processing:** Apache Spark (PySpark, Structured Streaming, MLlib)
* **Storage:** Elasticsearch 7.17 (Document Store), InfluxDB 1.8 (Time Series)
* **Visualization:** Grafana, Jupyter Lab
* **Libraries:** `pyspark`, `kafka-python`, `vaderSentiment`, `feedparser`
