# Real-Time Stream Analytics & Anomaly Detection Pipeline

An enterprise-grade, end-to-end data pipeline that ingests real-time financial transactions, processes them via a distributed messaging broker, and utilizes an unsupervised Machine Learning model to detect anomalous (fraudulent) activities on the fly. The system visualizes the live metrics and telemetry on an interactive web dashboard.

## 🏗️ System Architecture

The project demonstrates a modern streaming architecture combining Data Engineering practices with Real-Time Machine Learning inference:

1. **Transaction Simulation (Producer):** A Python script generating high-throughput synthetic financial transaction data, mimicking realistic user behavior and intentionally injecting anomalous fraud patterns (5%).
2. **Message Broker (Apache Kafka):** Ingests and streams the data asynchronously through a dedicated topic (`financial_transactions`), managed in an isolated Docker environment.
3. **ML Inference Engine (Isolation Forest):** An unsupervised learning model trained to recognize normal spending bounds and flag multi-feature anomalies based on amount and location.
4. **Live Telemetry Interface (Streamlit):** A clean, Grafana-inspired enterprise web dashboard consuming the analyzed stream to display live counts, fraud ratios, and a dynamic tracking data grid.

## 🛠️ Tech Stack

- **Infrastucture:** Docker, Docker Compose
- **Streaming & Messaging:** Apache Kafka, Zookeeper
- **Machine Learning:** Scikit-Learn (Isolation Forest)
- **Data Processing:** Pandas, NumPy
- **Dashboard & UI:** Streamlit

## 🚀 Getting Started

### Prerequisites
Make sure you have **Docker Desktop** running on your system and Python 3.9+ installed.

### 1. Clone & Set Up Environment
```bash
git clone <your-repository-url>
cd github1
python3 -m venv .venv
source .venv/bin/activate
pip install kafka-python scikit-learn pandas streamlit