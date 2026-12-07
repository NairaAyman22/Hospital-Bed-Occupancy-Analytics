SELECT * FROM admissions_hourly;
SELECT * FROM admissions_daily;
SELECT * FROM admissions_weekday;

SELECT SUM(admissions) AS total_admissions,
       SUM(discharges) AS total_discharges
FROM admissions_daily;

SELECT * FROM peak_times;

SELECT * FROM waiting_department;
SELECT * FROM waiting_hourly;
SELECT * FROM waiting_alerts;

SELECT * FROM bed_occupancy
ORDER BY snapshot_time DESC;

SELECT * FROM occupancy_alerts;

SELECT * FROM bed_occupancy
WHERE total_beds <>
      occupied_beds + available_beds + maintenance_beds;