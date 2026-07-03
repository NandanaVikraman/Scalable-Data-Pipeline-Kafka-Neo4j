# Scalable Data Pipeline — Kafka & Kubernetes

A real-time streaming data pipeline that ingests NYC taxi trip records through Kafka and lands them as a graph in Neo4j, orchestrated on Kubernetes (Minikube) via Helm and `kubectl`. Built for CSE 511 (Data Processing at Scale) at Arizona State University, extending the [Graph Data Processing](https://github.com/NandanaVikraman/Graph-Data-Processing-Neo4j) project from a single Docker container into a multi-service, orchestrated pipeline.

## Architecture

```
data_producer.py (outside cluster)
        │  reads yellow_tripdata_2022-03.parquet, publishes JSON trip records
        ▼
Kafka topic "nyc_taxicab_data"  ◀── Zookeeper (coordinates the Kafka broker)
        │
        ▼
Kafka Connect (custom image: change1472/cse511-kafka-neo4j-connector)
        │  Neo4j Sink Connector — applies a Cypher MERGE per message
        ▼
Neo4j (Helm chart, GDS plugin installed)
        (:Location)-[:TRIP {distance, fare}]->(:Location)
```

Everything runs inside a local Minikube cluster. `data_producer.py` runs outside the cluster and reaches Kafka via `kubectl port-forward`.

## Components

| Component | What it does | Deployed via |
|---|---|---|
| Zookeeper | Coordinates the Kafka broker | `zookeeper-setup.yaml` (Deployment + Service) |
| Kafka | Ingests trip records published by `data_producer.py` onto the `nyc_taxicab_data` topic | `kafka-setup.yaml` (Deployment + Service) |
| Neo4j | Graph database storing the streamed data; GDS plugin installed for downstream analytics | `neo4j-values.yaml` (Helm chart values) + `neo4j-service.yaml` |
| Kafka Connect + Neo4j Sink | Consumes from the Kafka topic and writes into Neo4j via a Cypher template | `kafka-neo4j-connector.yaml`, launching a pre-built connector image |

The connector image (`change1472/cse511-kafka-neo4j-connector`) was provided by the course with the Neo4j Kafka Connect plugin already installed — `connector-source-reference/` in this repo holds the actual Dockerfile/`init.sh`/sink config that image was built from, included for anyone curious what's inside that "black box."

## Sink Transformation

Each Kafka message is a JSON-encoded trip record (`trip_distance`, `PULocationID`, `DOLocationID`, `fare_amount`). The Neo4j Sink Connector applies this Cypher query per message (`connector-source-reference/sink.neo4j.json`):

```cypher
MERGE (p:Location {name: toInteger(event.PULocationID)})
MERGE (d:Location {name: toInteger(event.DOLocationID)})
MERGE (p)-[:TRIP {distance: toFloat(event.trip_distance), fare: toFloat(event.fare_amount)}]->(d)
```

— the same `Location`/`TRIP` graph schema as the single-container version of this project, just populated by a streaming pipeline instead of a bulk ETL script.

## Running It

Requires Minikube, `kubectl`, and Helm. See [`grader.md`](grader.md) for the exact sequence used to grade this (which doubles as the most reliable run-through).

```bash
minikube start --driver=docker --cpus=4 --memory=8192

# Step 1: Zookeeper + Kafka
kubectl apply -f zookeeper-setup.yaml
kubectl apply -f kafka-setup.yaml

# Step 2: Neo4j
helm repo add neo4j https://helm.neo4j.com/neo4j && helm repo update
helm install my-neo4j-release neo4j/neo4j -f neo4j-values.yaml
kubectl apply -f neo4j-service.yaml

# Step 3: Kafka Connect -> Neo4j sink
kubectl apply -f kafka-neo4j-connector.yaml

# Step 4: stream data in and verify
kubectl port-forward svc/neo4j-service 7474:7474 7687:7687 &
kubectl port-forward svc/kafka-service 9092:9092 &
pip install confluent-kafka pyarrow pandas
python3 data_producer.py
python3 tester.py
```

Neo4j auth is `neo4j` / `processingpipeline` — the assignment's fixed password for this local sandbox, not a real credential.

## Repository Layout

```
zookeeper-setup.yaml            # Zookeeper Deployment + Service
kafka-setup.yaml                # Kafka Deployment + Service
neo4j-values.yaml                # Helm values for the Neo4j chart (GDS plugin, auth)
neo4j-service.yaml                # Exposes Neo4j inside the cluster
kafka-neo4j-connector.yaml       # Launches the Kafka Connect + Neo4j Sink image
data_producer.py                 # Reads the parquet dataset, publishes trip records to Kafka
tester.py                        # Verifies the pipeline end-to-end
grader.md                        # The grading environment's exact command sequence
connector-source-reference/      # Source for the pre-built connector image (course-provided)
yellow_tripdata_2022-03.parquet  # NYC TLC Yellow Taxi trip records, March 2022 (public dataset)
```

## Dataset Source

`yellow_tripdata_2022-03.parquet` is public NYC Taxi & Limousine Commission (TLC) trip record data, included here for reproducibility. Official source and schema: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Tech Stack

Kubernetes (Minikube) · Helm · Apache Kafka · Kafka Connect · ZooKeeper · Neo4j · Neo4j GDS · Python

## Course Context

CSE 511 — Data Processing at Scale, Arizona State University. Project 2: Data Processing Pipeline, built and submitted individually. `data_producer.py`, `grader.md`, and `connector-source-reference/` are course-provided materials, included here (unmodified) alongside the four YAML files that were the actual graded submission, for anyone wanting to reproduce the full pipeline end-to-end.
