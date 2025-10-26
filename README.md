# 🛒 Real-time E-commerce Activity Pipeline

**A complete real-time data engineering project** that streams, processes, and stores live e-commerce user activity using **Kafka**, **Spark Structured Streaming**, and **HDFS** — all running in **Docker containers**.

---

## 🚀 Project Overview

This project simulates a real-world **e-commerce activity tracker**:

* A **Python Kafka Producer** continuously generates fake user actions (`view`, `add_to_cart`, `purchase`, etc.)
* The events are published to a **Kafka topic** (`user-activity`)
* **Spark Structured Streaming** reads these events in real-time, parses JSON, and performs **minute-wise aggregations**
* The results are stored in **Parquet format** on **HDFS**, ready for further analytics

---

## 🧠 Tech Stack

| Layer                | Technology                          | Purpose                                        |
| -------------------- | ----------------------------------- | ---------------------------------------------- |
| **Messaging**        | 🧩 Apache Kafka                     | Real-time data ingestion                       |
| **Coordination**     | 🦓 Zookeeper                        | Manages Kafka brokers                          |
| **Processing**       | ⚡ Apache Spark Structured Streaming | Real-time data aggregation                     |
| **Storage**          | 🗄️ Hadoop HDFS                     | Distributed data lake for raw + processed data |
| **Containerization** | 🐳 Docker & Docker Compose          | Deploys the entire pipeline easily             |
| **Simulation**       | 🐍 Python + Faker + kafka-python    | Generates realistic user activity              |

---

## 🏗️ Architecture

```
        +-----------------------+
        |  Python Producer      |
        | (Fake User Activity)  |
        +----------+------------+
                   |
                   ▼
          +----------------+
          |   Kafka Topic  |
          |  user-activity |
          +----------------+
                   |
                   ▼
          +--------------------+
          | Spark Structured   |
          | Streaming Consumer |
          +---------+----------+
                    |
      ┌─────────────┴──────────────────┐
      │                                │
      ▼                                ▼
+---------------+            +----------------------+
|  Raw JSON     |            | Aggregated Parquet   |
|  (Bronze)     |            | (Silver Layer)       |
|  in HDFS      |            | 1-min category counts|
+---------------+            +----------------------+
```

---

## 🧩 Components

### 1️⃣ **Kafka Producer (`producer/producer.py`)**

* Generates fake events using **Faker**
* Sends JSON messages to Kafka topic `user-activity`
* Example event:

```json
{
  "event_id": "b1f2d...",
  "user_id": "u431",
  "event_type": "purchase",
  "category": "electronics",
  "price": 299.99,
  "timestamp": "2025-10-26T11:10:24.234Z",
  "device": "android"
}
```

---

### 2️⃣ **Spark Structured Streaming (`spark/spark_stream.py`)**

* Reads Kafka stream (`user-activity`)
* Parses JSON into structured columns
* Adds event timestamp (`ts`) and partitions data by `date`
* Performs:

  * Raw sink → JSON
  * Aggregation → 1-minute counts per category
* Writes aggregated results as **Parquet** (columnar & compressed)

---

### 3️⃣ **HDFS Storage**

* Stores:

  * Raw JSON (bronze layer)
  * Aggregated Parquet (silver layer)
* Folder structure:

```
output/
 ├── data/
 │   ├── raw/user_activity/date=2025-10-26/
 │   └── processed/category_counts/date=2025-10-26/
 └── checkpoints/
```

---

### 4️⃣ **Docker Compose (`docker-compose.yml`)**

Spins up everything with one command:

* Zookeeper
* Kafka
* Hadoop NameNode & DataNode
* Spark Master, Worker & History Server

---

## 🧭 How to Run the Project (Step-by-Step)

### 🧩 **1️⃣ Start all services**

```bash
docker compose up -d
```

Starts Zookeeper, Kafka, Hadoop (HDFS), and Spark (Master, Worker, History Server).

---

### 🕐 **2️⃣ Wait for Kafka to be ready**

```bash
bash wait-for-kafka.sh
```

Checks that Kafka is running and reachable before continuing.

---

### 📦 **3️⃣ Create Kafka topic**

```bash
bash create_topics.sh
```

Creates the topic `user-activity` where events will be published.

---

### 🐍 **4️⃣ Start the data producer**

```bash
cd producer
pip install -r requirements.txt
python producer.py
```

This generates fake user activity events and sends them live to Kafka every half second.

---

### ⚡ **5️⃣ Start the Spark streaming job**

```bash
cd spark
spark-submit --master spark://localhost:7077 spark_stream.py
```

Spark connects to Kafka, processes incoming data, performs aggregations, and stores both raw and processed results into HDFS.

---

### 📊 **6️⃣ View outputs**

* **Live output in Spark console:**
  You’ll see updates like:

  ```
  +-------------------+-------------------+-----------+-----+
  |window_start       |window_end         |category   |count|
  +-------------------+-------------------+-----------+-----+
  |2025-10-26 16:00:00|2025-10-26 16:01:00|fashion    |8    |
  |2025-10-26 16:00:00|2025-10-26 16:01:00|electronics|5    |
  +-------------------+-------------------+-----------+-----+
  ```

* **Check HDFS UI:** [http://localhost:9870](http://localhost:9870)

* **Check Spark UI:** [http://localhost:8080](http://localhost:8080)

* **History Server:** [http://localhost:18080](http://localhost:18080)

---

### 🛑 **7️⃣ Stop all services**

```bash
docker compose down
```

Stops and cleans up all containers.

---

## 🧰 Helper Scripts

| Script              | Description                          |
| ------------------- | ------------------------------------ |
| `wait-for-kafka.sh` | Waits until Kafka is up and ready    |
| `create_topics.sh`  | Creates Kafka topic `user-activity`  |
| `producer.py`       | Generates and sends fake user events |
| `spark_stream.py`   | Processes and stores real-time data  |

---

## 📦 Folder Structure

```
realtime-ecom-pipeline/
│
├── docker-compose.yml        # Cluster setup
├── create_topics.sh          # Topic creation script
├── wait-for-kafka.sh         # Kafka readiness check
│
├── producer/
│   ├── producer.py           # Event generator
│   └── requirements.txt
│
├── spark/
│   └── spark_stream.py       # Spark streaming job
│
└── README.md
```

---

## ⚡ Key Learnings

✅ How to integrate **Kafka → Spark → HDFS** in a real-time data pipeline
✅ How to run big data tools using **Docker Compose**
✅ How **Parquet** and **checkpointing** ensure efficient and fault-tolerant streaming
✅ How to simulate real data streams using **Faker + KafkaProducer**

---

## 🧑‍💻 Author

**[Ansh Singhal]**
💼 Aspiring Data Engineer / Software Developer
📫 [anshsinghal548@gmail.com](mailto:anshsinghal548@gmail.com)

---

Would you like me to give you a **short 2–3 sentence summary** you can say aloud in interviews when asked “Can you briefly explain your project?” (so it sounds natural and confident)?
