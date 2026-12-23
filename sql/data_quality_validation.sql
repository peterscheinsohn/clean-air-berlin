-- Silver quality KPIs; assumes non-null composite keys and nonempty table.
SELECT COUNT(*) AS total_measurements_count,
    COUNT(*) FILTER (WHERE no2_value IS NULL) AS missing_values,
    (COUNT(*) - COUNT(*) FILTER (WHERE no2_value IS NULL)) / COUNT(*) * 100 AS completeness_rate,
    (COUNT(*) - COUNT(DISTINCT station_code, datetime_start)) / COUNT(*) * 100 AS duplicated_rate
FROM workspace.default.stations_silver;

-- Composite key uniqueness: expected result is zero rows.
SELECT station_code, datetime_start, COUNT(*) AS duplicate_count
FROM workspace.default.stations_silver
GROUP BY station_code, datetime_start
HAVING duplicate_count > 1;
