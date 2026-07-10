# Real-Time IoT Anomaly Detection on Azure

An end-to-end, real-time data pipeline that ingests simulated IoT sensor readings, detects anomalies as they happen using a built-in machine-learning function, and persists the flagged events for further analysis — built entirely on Microsoft Azure.

## Overview

IoT sensors (temperature, pressure) produce a continuous stream of data. Abnormal readings can signal equipment failure or a safety risk, so they need to be caught the moment they occur — waiting to collect data and run batch analysis is too slow.

This project streams simulated sensor data through Azure, scores every reading in real time with the `AnomalyDetection_SpikeAndDip` function over a 120-second sliding window, and writes only the anomalous records to storage — producing a clean, queryable dataset of anomaly events.

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌─────────────────────┐     ┌──────────────┐
│   Python     │     │    Azure     │     │       Azure         │     │    Azure     │
│   Producer   │────▶│  Event Hub   │────▶│  Stream Analytics   │────▶│ Blob Storage │
│ (simulated   │     │  (iot-data)  │     │  (SQL query + ML    │     │ (anomalies   │
│  sensors)    │     │  ingestion   │     │   anomaly detection)│     │  container)  │
└──────────────┘     └──────────────┘     └─────────────────────┘     └──────────────┘
      JSON               real-time            IsAnomaly = 1              JSON records
                         buffering            filter
```

The flow: a Python producer sends JSON sensor readings to an Event Hub. An Azure Stream Analytics job reads that live stream, scores each reading for anomalies, keeps only the rows flagged `IsAnomaly = 1`, and routes them to a Blob Storage container as JSON.

## Tech Stack

| Component | Service | Role |
|---|---|---|
| Ingestion | Azure Event Hubs | High-throughput, real-time event ingestion |
| Processing | Azure Stream Analytics | SQL-based stream processing with built-in ML anomaly detection |
| Storage | Azure Blob Storage | Durable storage of flagged anomaly records as JSON |
| Producer | Python (`azure-eventhub` SDK) | Simulates IoT sensors and sends telemetry |
| Grouping | Azure Resource Group | Logical container for all resources (`anomaly-rg`) |

## How It Works

**1. Data ingestion** — The Python producer (`src/eventhub_producer.py`) generates simulated sensor readings (`sensor_id`, `temperature`, `pressure`, `timestamp`) as JSON and sends them to the `iot-data` event hub. Roughly 10% of temperature readings are deliberately pushed outside the normal range to simulate anomalies.

**2. Real-time processing** — The Stream Analytics job (`query/anomaly_detection.sql`) reads the live stream as input. The `AnomalyDetection_SpikeAndDip` function scores every reading over a 120-second sliding window, assigning an anomaly score and an `IsAnomaly` flag. Only rows where `IsAnomaly = 1` are passed through.

**3. Storage** — Flagged anomalies are written to the `anomalies` container in Blob Storage as JSON records, each including the anomaly score and flag. Because filtering happens in the query, only genuine anomalies are stored — the millions of normal readings are discarded.

## Key Design Decisions

- **Real-time over batch** — anomalies in equipment or safety contexts need to be caught instantly, not hours later in a batch job.
- **Built-in ML** — the `SpikeAndDip` function is machine-learning-based and learns what "normal" looks like from the data itself, so no custom model training or fixed thresholds are needed.
- **Event Hub as a buffer** — decouples the producer from the processor, absorbing traffic spikes so the pipeline stays stable under load.
- **Blob Storage sink** — simple and cost-effective for storing JSON records; the pipeline can also route to Azure SQL Database if relational querying is needed.

## Resilience

The architecture avoids a single point of failure. Event Hub retains data for a configurable window and replicates it across partitions, so if the Stream Analytics job restarts it resumes from its last checkpoint with no data loss. Blob Storage keeps multiple redundant copies of every record. For region-level failures, the pipeline can be deployed across multiple regions with Azure Site Recovery for disaster recovery.

## Repository Structure

```
.
├── README.md                       # This file
├── src/
│   └── eventhub_producer.py        # Python producer — simulates sensors, sends to Event Hub
├── query/
│   └── anomaly_detection.sql       # Azure Stream Analytics query (anomaly detection logic)
├── requirements.txt                # Python dependencies
├── .gitignore
└── LICENSE
```

## Setup

### Prerequisites
- An Azure subscription
- Python 3.9+
- An Event Hubs namespace and event hub
- A Stream Analytics job and a Blob Storage account

### Running the producer

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Set your Event Hub connection string and name as environment variables (never hard-code them):
   ```bash
   export EVENTHUB_CONNECTION_STR="your-connection-string-here"
   export EVENTHUB_NAME="iot-data"
   ```

3. Run the producer:
   ```bash
   python src/eventhub_producer.py
   ```

### Configuring Stream Analytics

1. Add an input pointing to your Event Hub (aliased `EventHubInput`).
2. Add an output pointing to your Blob container (aliased `BlobOutput`).
3. Paste the contents of `query/anomaly_detection.sql` into the query editor.
4. Start the job, then run the producer — flagged anomalies will appear in the Blob container as JSON.

## Possible Extensions

- Route output to **Power BI** for a live anomaly dashboard.
- Swap Blob Storage for **Azure SQL Database** to enable relational querying.
- Add **Azure Machine Learning** integration for custom, multivariate anomaly models.
- Scale up Event Hub partitions and Streaming Units for higher-throughput workloads.

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
