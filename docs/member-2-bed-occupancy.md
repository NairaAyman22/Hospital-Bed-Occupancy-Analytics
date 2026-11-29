# Member 2: Bed Status and Occupancy

## Data contract

`data/schemas/bed_status.schema.json` defines one record per bed in a complete snapshot. Every record in the same snapshot shares `snapshot_id` and `timestamp`.

- `bed_id`: `DEPARTMENT-NNN`, for example `ICU-001` or `SURGERY-001`
- `department`: `ICU`, `ER`, `SURGERY`, or `OPD`
- `status`: `OCCUPIED`, `AVAILABLE`, or `MAINTENANCE`
- `patient_id`: `P-<number>` for occupied beds, `null` otherwise

The producer has configured counts for ICU (207), ER (25), and OPD (43). SURGERY has no fixed capacity value; its bed IDs are read from the first complete snapshot in the inventory file. The current inventory snapshot contains 30 unique SURGERY bed IDs, which is a count in the sample data, not an independently confirmed hospital capacity.

## How bed status is generated

`producers/bed_status_producer.py` keeps each bed's state between snapshots. It builds the SURGERY inventory from the first snapshot in `--inventory-file` (default: `data/sample_data/beds_sample.json`). Before overwriting the sample file, the producer reads its first snapshot and keeps those bed IDs.

For each later snapshot, beds can be admitted, discharged, moved into maintenance, or returned to service, using the probabilities configured near the top of the producer. Occupied and available counts can change while each snapshot keeps the same set of bed IDs.

```powershell
python producers/bed_status_producer.py --dry-run --snapshots 3
python producers/bed_status_producer.py --inventory-file data/sample_data/beds_sample.json --output data/sample_data/beds_sample.json --snapshots 6
python producers/bed_status_producer.py --bootstrap localhost:9092 --snapshots 0 --interval 10
```

The last command publishes continuously to `hospital_raw`. Inside Docker use `--bootstrap kafka:29092`. `--output` and `--dry-run` use a simulated clock (`--step-minutes`, default 15) and do not need Kafka.

## Calculate occupancy

`streaming/occupancy_analytics.py` calculates `total_beds` from the unique bed records in each snapshot, so SURGERY does not need a fixed capacity setting. It reports total, occupied, available, and maintenance beds, plus:

- `occupancy_rate_pct`: occupied beds / total beds
- `usable_occupancy_pct`: occupied beds / (total beds minus maintenance beds)

Modes (`--analysis`):

- `department`: history by snapshot and department
- `latest`: newest snapshot per department
- `quality`: counts of valid and invalid snapshot records

Run in the Spark container, where the project is mounted at `/opt/project`:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit /opt/project/streaming/occupancy_analytics.py --file /opt/project/data/sample_data/beds_sample.json --analysis latest
docker exec spark-master /opt/spark/bin/spark-submit /opt/project/streaming/occupancy_analytics.py --file /opt/project/data/sample_data/beds_sample.json --analysis quality
```

To read the live Kafka topic:

```powershell
docker exec spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 --exclude-packages org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api --conf spark.jars.ivy=/tmp/.ivy2 /opt/project/streaming/occupancy_analytics.py --bootstrap kafka:29092 --analysis latest
```

## Expected sample results

The current inventory snapshot contains 305 bed IDs: ICU 207, ER 25, OPD 43, and 30 SURGERY IDs. Six snapshots therefore produce 1,830 records. Quality mode should report all records as valid. In each row, `occupied_beds + available_beds + maintenance_beds` should equal `total_beds`. Occupied and available counts should vary between snapshots.
