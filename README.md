# Hospital Bed Occupancy Analytics

A student project for tracking hospital bed occupancy from bed status snapshots and analyzing how occupancy changes over time.

## Project Overview

The project simulates bed status updates across hospital departments and processes them through a streaming data pipeline. Occupancy analytics calculate occupied and available beds and the occupancy percentage from each snapshot.

The repository includes sample data, JSON schemas, data producers, streaming analytics, Docker services, and a dashboard.

> This project uses sample data for demonstration. It is not connected to a live hospital system.

## Technologies

- Apache Kafka for event streaming
- Apache Spark for streaming analytics
- Docker Compose for running the services
- Python for producers and project scripts
- JSON schemas for validating event data

## Pipeline

1. Bed status records are produced to Kafka.
2. Records are processed through the project’s data pipeline.
3. Spark calculates occupancy metrics from bed status snapshots.
4. The resulting analytics can be used by the dashboard.

The Kafka topics currently used by the project are:

- `hospital_raw`
- `hospital_clean`
- `hospital_alerts`

## Repository Structure

```text
dashboard/       Dashboard files
data/            Sample data and JSON schemas
docs/            Project documentation and data contracts
nifi/            NiFi configuration and resources
producers/       Data producers and Kafka configuration
scripts/         Helper scripts
storage/         Storage-related resources
streaming/       Spark streaming analytics
tests/           Project tests
```

## Department Capacities

The agreed sample capacities are:

| Department | Capacity |
|---|---:|
| ICU | 207 |
| ER | 25 |
| OPD | 43 |

Surgery bed records appear in the sample data, but no confirmed Surgery capacity was provided. The producer reads Surgery bed IDs from the inventory sample rather than assuming a separate capacity value.

## Getting Started

### Requirements

- Docker Desktop with Docker Compose
- Python 3
- Git

### Start the infrastructure

From the repository root, run:

```powershell
docker compose up -d kafka kafka-init spark-master spark-worker
```

Check the running containers:

```powershell
docker compose ps
```

Stop the services when finished:

```powershell
docker compose down
```

### Python dependencies

Install the project dependencies from the repository root:

```powershell
python -m pip install -r requirements.txt
```

## Sample Data and Schemas

Sample records are stored under `data/sample_data/`. JSON schemas are under `data/schemas/`.

The bed status schema describes records with a bed ID, department, status, patient ID, timestamp, and snapshot ID. A snapshot groups the bed records belonging to the same inventory update.

## Occupancy Analytics

Occupancy metrics are calculated from the bed statuses in each snapshot:

- **Occupied beds:** beds marked `OCCUPIED`
- **Available beds:** beds marked `AVAILABLE`
- **Occupancy percentage:** occupied beds divided by the department capacity, multiplied by 100

Because the analytics use snapshot data, the occupied and available counts and the occupancy percentage can change as new snapshots arrive.

## Project Documentation

See the `docs/` directory for the data contract and bed occupancy documentation.

## Project Status

This is an educational project demonstrating a streaming analytics workflow. The sample inputs and simulated updates are intended for development and demonstration.
