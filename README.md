# 🗳️ Real-Time Distributed Voting System

This project implements a **real-time election data pipeline** using:

- **Apache Kafka** – for streaming votes & voter data  
- **Apache Spark Structured Streaming** – for real-time aggregations  
- **PostgreSQL** – for transactional storage  
- **Streamlit / Superset / Elasticsearch** – for dashboards & analytics  
- **RandomUser API** – for synthetic voter & candidate generation  

---

# 📘 1. Voting Flow (Parties → Candidates → Voters → Winner)

This diagram illustrates how political parties lead to candidates, voters participate, and a final winner is produced.

![Parties to Winner](./system_flow.jpg)

# 🏗️ 2. System Architecture

This architecture shows the complete distributed pipeline including:

- Kafka ingestion  
- Spark real-time processing cluster  
- PostgreSQL  
- Output to dashboards (Streamlit)

![Voting System Architecture](./system_architecture.jpg)

# ⚙️ How the System Works

### **1️⃣ Data Generation**
Programs generate:
- Parties  
- Candidates  
- Voters  

Data is stored into PostgreSQL and streamed into Kafka topics like:

- `voters_topic`  
- `candidates_topic`

### **2️⃣ Vote Generator**
Listens to `voters_topic` and:
- Selects a random candidate  
- Builds a vote object  
- Inserts vote into PostgreSQL  
- Streams enriched vote events into `votes_topic`  

### **3️⃣ Spark Streaming Layer**
Spark Structured Streaming jobs:
- Read from `votes_topic`  
- Aggregate:
  - Votes per candidate  
  - Turnout by region (state)
- Output results to topics:
  - `aggregated_votes_per_candidate`
  - `aggregated_turnout_by_location`

### **4️⃣ Dashboards**
- **Streamlit** → real-time vote dashboard  
- **Superset** → BI analytics  
- **Elasticsearch/Kibana** → indexing & search  

---

# 🛢️ PostgreSQL Schema

### ✓ `voters`  
Stores voter records.

### ✓ `candidates`  
Stores candidate metadata.

### ✓ `votes`  
Stores each voter’s vote with timestamps.
