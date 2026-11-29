# Member 2: Bed Status and Occupancy

## Data contract

`data/schemas/bed_status.schema.json` defines one record per bed in a complete snapshot. Every record in the same snapshot shares `snapshot_id` and `timestamp`. `status` is `OCCUPIED`, `AVAILABLE`, or `MAINTENANCE`; occupied beds have a `patient_id`, and the other statuses use `null`. Bed identifiers use `DEPARTMENT-NNN` (for example, `ICU-001`).

## Generate bed status

The producer publishes to `hospital_raw`, which is already created by the Compose setup. It defaults to 12 ICU, 20 ER, and 30 surgery beds and makes one snapshot. The default occupied proportions are 80%, 55%, and 70%.

```powershell
python producers/bed_status_producer.py --dry-run
python producers/bed_status_producer.py --bootstrap localhost:9092 --snapshots 1
```

Run continuously with `--snapshots 0 --interval 30`. When running the producer inside Docker, use `--bootstrap kafka:29092`.

## Calculate occupancy

The Spark job groups by snapshot and department, and reports total, occupied, available, and maintenance beds plus occupancy percentage. Since every snapshot has a distinct ID, the same bed in a later snapshot is not added to an earlier snapshot's total.

```powershell
python streaming/occupancy_analytics.py --file data/sample_data/beds_sample.json
python streaming/occupancy_analytics.py --bootstrap localhost:9092
```

Use `--analysis quality` to count valid and invalid records. In the Docker Spark container, the project is mounted at `/opt/project` and Kafka is reachable at `kafka:29092`.
