-- Overall weighted average NO2 by station
SELECT station_code,
    SUM(avg_no2_concentration * total_non_null_values)
    / SUM(total_non_null_values) AS avg_no2_concentration
FROM workspace.default.stations_monthly_gold
GROUP BY station_code
ORDER BY avg_no2_concentration DESC;

-- Monthly spatial heterogeneity (rounding matches the dashboard)
WITH cte AS (
    SELECT measurement_month,
        ROUND(MAX(avg_no2_concentration), 2) AS highest_monthly_avg,
        ROUND(MIN(avg_no2_concentration), 2) AS lowest_monthly_avg
    FROM workspace.default.stations_monthly_gold
    GROUP BY measurement_month
)
SELECT measurement_month, highest_monthly_avg, lowest_monthly_avg,
    ROUND(highest_monthly_avg / lowest_monthly_avg, 2) AS max_to_min_ratio
FROM cte
ORDER BY max_to_min_ratio DESC;

-- Measurement value completeness in Gold
SELECT ROUND(SUM(total_non_null_values) / SUM(total_measurements) * 100, 2)
    AS total_non_null_percentage
FROM workspace.default.stations_monthly_gold;
