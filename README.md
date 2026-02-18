# Scalable Real-Time Graph Analytics Pipeline (Neo4j + Kafka + Kubernetes)

**Author:** Sai Teja Bandaru  
**Project:** Scalable Data Pipeline for Real-Time Graph Analytics  
**Short:** Ingest NYC Yellow Taxi trip data into Kafka, stream into Neo4j, run GDS algorithms (PageRank, BFS) and orchestrate services with Kubernetes/Helm.

---

## Repository contents

- `data_producer.py` — Kafka producer that reads a Parquet file (e.g. `yellow_tripdata_2022-03.parquet`), filters trips (Bronx), converts rows to JSON, and publishes to topic `nyc_taxicab_data`. :contentReference[oaicite:4]{index=4}  
- `interface.py` — A small Neo4j client with `bfs()` and `pagerank()` methods that use the Graph Data Science (GDS) library. It demonstrates how to project the graph and run algorithms. :contentReference[oaicite:5]{index=5}  
- `kafka-neo4j-connector.yaml` — Kafka Connect configuration to stream Kafka topic → Neo4j (mapping topics to nodes/relationships). *(Included in repo)*  
- `zookeeper-setup.yaml`, `kafka-setup.yaml` — Kubernetes manifests for Zookeeper and Kafka. *(Included in repo)*  
- `neo4j-values.yaml`, `neo4j-service.yaml` — Helm values and service manifest for deploying Neo4j on Kubernetes. *(Included in repo)*  
- `grader.md` — Steps the grader will execute to validate the pipeline (minikube, kubectl, helm, port-forward, run producer). Use this to reproduce grading steps. :contentReference[oaicite:6]{index=6}  
- `1234335377_CSE511_PORTFOLIO_REPORT (2).pdf` — Project report describing methodology, results, and evaluation. :contentReference[oaicite:7]{index=7}

---

## Prerequisites (local dev / grading environment)

- `minikube`, `kubectl`, `helm` installed and in PATH (grader assumes these exist). :contentReference[oaicite:8]{index=8}  
- A machine with sufficient RAM (Neo4j + Kafka + Zookeeper in minikube can be memory hungry)  
- Python 3.8+ and `pip`  
- Required Python packages (example): `confluent_kafka`, `pyarrow`, `pandas`, `neo4j`  
- The source Parquet file `yellow_tripdata_2022-03.parquet` (or adapt `data_producer.py` to use your dataset path)

---

## Quickstart — run the pipeline locally (what the grader runs)

> These commands mirror the automated grading sequence described in `grader.md`. Follow in separate terminals as noted.

1. Start minikube (example):
```bash
minikube start
```
2. Deploy Zookeeper and Kafka:
```bash
kubectl apply -f zookeeper-setup.yaml
kubectl apply -f kafka-setup.yaml
```
3. Install Neo4j (Helm) and create the service:
```bash
helm install my-neo4j-release neo4j/neo4j -f neo4j-values.yaml
kubectl apply -f neo4j-service.yaml
```
4. Deploy the Kafka → Neo4j connector:
```bash
kubectl apply -f kafka-neo4j-connector.yaml
```
5. Port-forward Neo4j and Kafka (keep these running):
```bash
kubectl port-forward svc/neo4j-service 7474:7474 7687:7687
kubectl port-forward svc/kafka-service 9092:9092
```
6. Start streaming taxi data into Kafka:
```bash
python3 data_producer.py
```
## Run graph analytics (Neo4j GDS)
Use interface.py to run BFS and PageRank after data is ingested:
```bash
from interface import Interface

db = Interface("neo4j://localhost:7687", "neo4j", "project1phase2")

print(db.pagerank(max_iterations=20))
print(db.bfs(start_node="259", target_nodes=["18", "167", "136"]))

db.close()
```

## Notes

- Producer streams NYC Yellow Taxi trips as JSON to Kafka topic nyc_taxicab_data. 
- Neo4j GDS runs graph algorithms over LocationID-based nodes/edges.  

---