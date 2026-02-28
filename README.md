# 🚀 Real-Time Sentiment Analysis Pipeline

![Architecture](https://img.shields.io/badge/Architecture-Streaming-blue)
![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED?logo=docker&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-✓-black?logo=apachekafka)
![Spark](https://img.shields.io/badge/Apache_Spark-✓-E25A1C?logo=apachespark)
![Hadoop](https://img.shields.io/badge/Hadoop_HDFS-✓-yellow)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)

A comprehensive real-time data streaming and sentiment analysis pipeline designed to capture, process, and analyze live data streams. Currently configured for **YouTube Live Comment Analysis** (perfect for live events, sports matches, etc.), the system detects trending topics, sentiment pulses, and top contributors in real time.

## 🏗️ Architecture Stack
1. **Data Ingestion**: Python Producers capturing data from YouTube APIs.
2. **Message Broker**: Apache Kafka & Zookeeper handling high-throughput real-time streams.
3. **Data Processing**: Apache Spark (Structured Streaming) for stream processing and sentiment analysis.
4. **Data Lake / Storage**: Hadoop (HDFS) and Apache Hive for scalable data warehousing.
5. **Visualization**: Streamlit providing a responsive, real-time premium dashboard.
6. **Infrastructure**: Fully containerized using Docker & Docker Compose for one-click deployment.

## 📁 Project Structure
- `/kafka`: Producer scripts and Dockerfiles to ingest YouTube comments.
- `/spark`: PySpark streaming jobs to process data and compute metrics.
- `/hive`: Configuration and scripts to initialize the Hive Metastore and tables.
- `/visualization`: Streamlit dashboard application.
- `/scripts`: Automation scripts (e.g., `start.sh`) for seamless orchestration.

## ⚙️ Prerequisites
- [Docker & Docker Compose](https://docs.docker.com/get-docker/) installed on your machine.
- A YouTube API Key (if analyzing YouTube Live streams).

## 🚀 Quick Start

1. **Clone the repository:**
   ```bash
   git clone https://github.com/votre-nom-utilisateur/Real_Time_Sentiment_Analysis.git
   cd Real_Time_Sentiment_Analysis
   ```

2. **Configure your environment variables:**
   Copy the provided `.env.example` file to create your own `.env` file at the root of the project:
   ```bash
   cp .env.example .env
   ```
   Then, open the `.env` file and add your API keys:
   ```env
   YOUTUBE_API_KEY=your_actual_api_key_here
   YOUTUBE_LIVE_URLS=https://www.youtube.com/live/ID_VIDEO
   ```

3. **Start the pipeline:**
   Run the orchestration script to start all Docker containers, initialize Hadoop/Hive databases, and launch the Spark Streaming job.
   ```bash
   ./scripts/start.sh
   ```

4. **Access the Dashboard:**
   Open your browser and navigate to the Streamlit Dashboard:
   👉 **[http://localhost:8501](http://localhost:8501)**

## 📖 Detailed Guide
For a complete guide on how to monitor the match/event, interpret the dashboard metrics (Pulse Peaks, Trending Topics, Top Contributors), and instructions to safely shut down or reset the system, please refer to the **[GUIDE.md](./GUIDE.md)**.

## 🛑 Stopping the System
To stop the services while **keeping your data** safe in HDFS:
```bash
docker-compose down
```

To stop the services and **wipe all data** (clean slate for a new event):
```bash
docker-compose down -v
```

## 📄 License
This project is licensed under the [MIT License](LICENSE).
