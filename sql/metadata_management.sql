-- Monthly Gold column documentation in Unity Catalog
ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN avg_no2_concentration
COMMENT 'Monthly mean of hourly NO2 values in µg/m³, excluding NULL values.';

ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN min_no2_concentration
COMMENT 'Minimum hourly NO2 concentration for the month in µg/m³.';

ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN max_no2_concentration
COMMENT 'Maximum hourly NO2 concentration for the month in µg/m³.';

ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN total_measurements
COMMENT 'Total number of hourly records, including NULL values.';

ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN total_non_null_values
COMMENT 'Number of hourly records with non-null NO2 values.';

ALTER TABLE workspace.default.stations_monthly_gold
ALTER COLUMN missing_measurements
COMMENT 'Number of existing hourly records with NULL NO2 values. Does not include absent records.';
