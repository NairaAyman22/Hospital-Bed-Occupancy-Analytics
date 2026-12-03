# Member 3: Waiting-Time Data, NiFi Timestamp Validation, Spark Waiting-Time Analytics

## Data contract

`data/schemas/waiting_time.schema.json` describes one waiting event. It has the same fields as the admissions
events (`event_id`, `event_type`, `patient_id`, `department`, `bed_id`, `timestamp`, `wait_minutes`) with
`event_type = WAITING` and `bed_id = null`. The timestamp looks like `2017-04-01T00:43:46` (no timezone).
`wait_minutes` is a whole number from 0 to 240. Departments: ICU, ER, OPD.

## Producer

`producers/waiting_time_producer.py` reads the HDHI CSV and sends one WAITING event per patient to `hospital_raw`.
The data has no real waiting time, so `wait_minutes` is generated randomly for each department.
About 5% extra messages are intentionally bad (empty or wrong timestamp, negative wait, unknown department,
missing patient_id) so NiFi has something to reject.

The settings are at the top of the file (`CSV_FILE`, `TOPIC`, `BOOTSTRAP`, `DELAY`, `BAD_RATE`, `LIMIT`, `DRY_RUN`).
Set `DRY_RUN = True` to only print the messages without sending them to Kafka. Set it to `False` to publish them.

```powershell
python producers/waiting_time_producer.py
```

Use `BOOTSTRAP = "kafka:29092"` when the script runs inside Docker, and `localhost:9092` from your own computer.

## NiFi timestamp validation

Process group `Waiting_Time_Validation` at `https://localhost:8443/nifi`:

1. **ConsumeKafka_2_6**: brokers `kafka:29092`, topic `hospital_raw`, group id `waiting-time-consumer`, offset reset `earliest`.
2. **EvaluateJsonPath**: destination `flowfile-attribute`, properties `event_type` = `$.event_type`, `patient_id` = `$.patient_id`,
   `department` = `$.department`, `timestamp` = `$.timestamp`, `wait_minutes` = `$.wait_minutes`.
3. **RouteOnAttribute** (route to property name): `waiting` = `${event_type:equals('WAITING')}`. Other events (admissions, beds) are not handled here.
4. **ValidateRecord**: JsonTreeReader with the Avro schema of the waiting event, JsonRecordSetWriter. It checks the structure and types
   (a missing field or a null `timestamp` is invalid).
5. **Waiting_Fields_Validation** (RouteOnAttribute) checks:
   - `valid_department` = `${department:trim():toUpper():matches('^(ICU|ER|OPD)$')}`
   - `valid_time` = `${timestamp:matches('^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}$')}`
   - `valid_wait_max` = `${wait_minutes:toNumber():le(240)}`
   - `valid_wait_min` = `${wait_minutes:toNumber():ge(0)}`

   Routing Strategy: Route to 'match' if all match.
6. `matched` goes to **PublishKafka_2_6** with topic `hospital_clean`.
   `unmatched` and the `invalid` relationship of ValidateRecord go to **PublishKafka_2_6** with topic `hospital_invalid`.
   `failure` relationships go to `LogAttribute`.
   
ValidateRecord checks the record structure and data types using the configured JsonTreeReader and JsonRecordSetWriter.
The additional Waiting_Fields_Validation processor checks the department, timestamp format, and waiting-time range.
The timestamp regex checks the format only; Spark performs additional timestamp parsing.
The flow was tested successfully: valid events go to `hospital_clean`, while invalid events go to `hospital_invalid`.
Export the flow with "Download flow definition" to `nifi/waiting_time_validation.json`.

## Spark analytics

`streaming/waiting_time_analytics.py` reads `hospital_clean`, keeps only valid events, and prints a result
that updates every few seconds. Choose the analysis with `ANALYSIS` at the top of the file:

- `department`: number of patients, average, minimum and maximum waiting time per department
- `hour`: number of patients and average waiting time grouped by hour and department.
- `alerts`: share of patients who waited longer than `THRESHOLD` minutes (10% or more prints NEEDS MORE STAFF)

To test without Kafka, set `TEST_FILE = "data/sample_data/waiting_time_sample.json"` and run
`python streaming/waiting_time_analytics.py`.

Inside the Spark container (the project is mounted at `/opt/project`):

```powershell
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/project/streaming/waiting_time_analytics.py
```
Change `BOOTSTRAP` to `kafka:29092` in the file first.
