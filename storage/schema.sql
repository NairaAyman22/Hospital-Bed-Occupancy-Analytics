CREATE TABLE departments (department VARCHAR(20) PRIMARY KEY);

INSERT INTO departments VALUES ('ICU'), ('ER'), ('OPD'), ('SURGERY')
ON CONFLICT DO NOTHING;

CREATE TABLE admissions_hourly (
    department VARCHAR(20) REFERENCES departments(department),
    hour INT CHECK (hour BETWEEN 0 AND 23),
    admissions BIGINT,
    discharges BIGINT,
    PRIMARY KEY (department, hour)
);

CREATE TABLE admissions_daily (
    department VARCHAR(20) REFERENCES departments(department),
    day DATE,
    admissions BIGINT,
    discharges BIGINT,
    PRIMARY KEY (department, day)
);

CREATE TABLE waiting_department (
    department VARCHAR(20) PRIMARY KEY REFERENCES departments(department),
    patients BIGINT,
    avg_wait DOUBLE PRECISION,
    min_wait INT,
    max_wait INT
);

CREATE TABLE waiting_hourly (
    department VARCHAR(20) REFERENCES departments(department),
    hour INT CHECK (hour BETWEEN 0 AND 23),
    patients BIGINT,
    avg_wait DOUBLE PRECISION,
    PRIMARY KEY (department, hour)
);


CREATE TABLE waiting_alerts (
    department VARCHAR(20) PRIMARY KEY REFERENCES departments(department),
    patients BIGINT,
    long_waits BIGINT,
    long_wait_percent DOUBLE PRECISION,
    alert VARCHAR(30)
);


CREATE TABLE bed_occupancy (
    snapshot_id TEXT,
    department VARCHAR(20) REFERENCES departments(department),
    snapshot_date DATE,
    snapshot_time TIMESTAMP,
    total_beds BIGINT,
    occupied_beds BIGINT,
    available_beds BIGINT,
    maintenance_beds BIGINT,
    occupancy_rate_pct DOUBLE PRECISION,
    usable_occupancy_pct DOUBLE PRECISION,
    occupancy_status VARCHAR(20),
    threshold_pct INT,
    PRIMARY KEY (snapshot_id, department),
    CHECK (total_beds = occupied_beds + available_beds + maintenance_beds)
);


CREATE VIEW admissions_weekday AS
SELECT department,
       EXTRACT(DOW FROM day)::INT + 1 AS weekday_num,
       TO_CHAR(day, 'Dy') AS weekday,
       SUM(admissions) AS admissions,
       SUM(discharges) AS discharges
FROM admissions_daily
GROUP BY department, weekday_num, weekday;

CREATE VIEW occupancy_alerts AS
SELECT *
FROM bed_occupancy
WHERE occupancy_status = 'HIGH_OCCUPANCY';

CREATE VIEW peak_times AS
WITH periods AS (
    SELECT department, 'hour' AS period_type,
           hour::TEXT AS period, admissions, discharges
    FROM admissions_hourly

    UNION ALL

    SELECT department, 'weekday', weekday, admissions, discharges
    FROM admissions_weekday
),
totals AS (
    SELECT * FROM periods

    UNION ALL

    SELECT 'HOSPITAL', period_type, period,
           SUM(admissions), SUM(discharges)
    FROM periods
    GROUP BY period_type, period
),
ranked AS (
    SELECT department, period_type, period, metric, value,
           DENSE_RANK() OVER (
               PARTITION BY department, period_type, metric
               ORDER BY value DESC
           ) AS rank
    FROM totals
    CROSS JOIN LATERAL (
        VALUES ('admissions', admissions),
               ('discharges', discharges)
    ) AS m(metric, value)
    WHERE value > 0
)
SELECT department, period_type, period, metric, value
FROM ranked
WHERE rank = 1;