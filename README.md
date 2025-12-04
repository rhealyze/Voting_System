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

# 🏗️ 3. System Architecture

This architecture shows the complete distributed pipeline including:

- Kafka ingestion  
- Spark real-time processing cluster  
- PostgreSQL  
- Output to dashboards (Streamlit)  

![Voting System Architecture](./system_architecture.jpg)
