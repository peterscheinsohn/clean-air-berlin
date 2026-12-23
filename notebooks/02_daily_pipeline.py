# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Clean Air Berlin — Daily incremental pipeline
# MAGIC Reads existing Bronze, appends new hourly records, rebuilds Silver and Gold. Requires the historical Bronze table to exist.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration and incremental extraction

# COMMAND ----------

import requests
from pyspark.sql.functions import avg, min, max, count, to_timestamp, expr, current_date, date_sub

url = "https://luftdaten.umweltbundesamt.de/api-proxy/measures/json"
stations = ["DEBE010", "DEBE065", "DEBE068", "DEBE069", "DEBE056"]
df_bronze = spark.table("workspace.default.stations_bronze")
last_loaded = df_bronze.groupBy("station_code").agg(max(to_timestamp("datetime_start")).alias("latest_measurement"))
last_loaded = last_loaded.withColumn("next_loaded_measurement", expr("latest_measurement + INTERVAL 1 HOUR"))
last_loaded = last_loaded.withColumn("end_load_date", date_sub(current_date(), 1))
last_loaded.show()

# COMMAND ----------

last_loaded_values = last_loaded.collect()
if {r.station_code for r in last_loaded_values} != set(stations):
    raise ValueError("Unexpected or missing stations in Bronze")
new_measurements = []
for element in last_loaded_values:
    if element.next_loaded_measurement is None:
        raise ValueError(f"Missing watermark for {element.station_code}")
    params = {"station": element.station_code, "component": 5, "scope": 2,
              "date_from": element.next_loaded_measurement.strftime("%Y-%m-%d"),
              "date_to": element.end_load_date.strftime("%Y-%m-%d"),
              "time_from": 1, "time_to": 24}
    if params["date_from"] > params["date_to"]:
        print(f"{element.station_code}: No new data to load")
        continue
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    for station_number, details in response.json()["data"].items():
        for start_time, numbers in details.items():
            new_measurements.append([element.station_code, station_number, start_time, numbers[2]])
print("Fetched rows:", len(new_measurements))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze validation and append

# COMMAND ----------

# Explicit schema also supports an empty batch.
df_bronze_updated = spark.createDataFrame(new_measurements, schema=df_bronze.schema)
if new_measurements:
    duplicates_check = df_bronze_updated.groupBy("station_code", "datetime_start").count().filter("count > 1").count()
    if duplicates_check > 0:
        raise ValueError("Duplicate keys in incoming batch")
    invalid_values = df_bronze_updated.filter(
        df_bronze_updated["station_code"].isNull() |
        to_timestamp(df_bronze_updated["datetime_start"]).isNull()
    ).count()
    if invalid_values > 0:
        raise ValueError("Missing or invalid critical keys")
    # The API requests whole days; exclude already persisted keys on partial-day retries.
    df_bronze_updated = df_bronze_updated.join(
        spark.table("workspace.default.stations_bronze").select("station_code", "datetime_start"),
        on=["station_code", "datetime_start"], how="left_anti"
    ).select(*df_bronze.columns)
    new_count = df_bronze_updated.count()
    if new_count > 0:
        df_bronze_updated.write.format("delta").mode("append").saveAsTable("workspace.default.stations_bronze")
    print("Appended rows:", new_count)
else:
    print("Appended rows: 0")

# COMMAND ----------

df_bronze_full=spark.table("workspace.default.stations_bronze")
stations_check=df_bronze_full.groupBy("station_code").count().show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver and diagnostic checks

# COMMAND ----------

df_silver = spark.table("workspace.default.stations_bronze")
df_silver.count()

# COMMAND ----------

from pyspark.sql.functions import to_timestamp
df_silver = df_silver.withColumn("datetime_start", to_timestamp("datetime_start"))

# COMMAND ----------

invalid_values = df_silver.filter(
    df_silver["station_code"].isNull()|
    df_silver["datetime_start"].isNull()
).count()

if invalid_values > 0:
    raise ValueError("Missing station_code or datetime_start detected")

print("station measurements validation passed")
print("Missing NO2:", df_silver.filter(df_silver["no2_value"].isNull()).count())

# COMMAND ----------

duplicates_check = df_silver.groupBy(["station_code","datetime_start"]).count().filter("count >1").count()

if duplicates_check > 0:
    raise ValueError("Duplicated entries with same station_code and datetime_start are detected")

df_silver.groupBy("station_code").count().show()
print("Validation passed")

# COMMAND ----------

from pyspark.sql.functions import datediff, current_date, lit
df_silverdesc=df_silver.groupBy("station_code").count()
df_silverdesc=df_silverdesc.withColumn(
    "days_since_start",
    datediff(current_date(), lit("2025-01-01"))
)
df_silverdesc=df_silverdesc.withColumn("missing_records", df_silverdesc["days_since_start"]*24-df_silverdesc["count"])
df_silverdesc=df_silverdesc.withColumn("completeness_rate", (df_silverdesc["days_since_start"]*24-df_silverdesc["missing_records"])/(df_silverdesc["days_since_start"]*24)*100)
missing_records=df_silverdesc.filter("missing_records != 0").count()
if missing_records >0:
    print("Warning: station record counts differ from expected!")
else:
    print("Station records are complete for all stations!")
df_silverdesc.show()

# COMMAND ----------

from pyspark.sql.functions import countDistinct
(df_silver.filter(df_silver["no2_value"].isNull())
 .groupBy("datetime_start").agg(countDistinct("station_code").alias("affected_stations"))
 .filter("affected_stations > 1").show())

# COMMAND ----------


df_stations=spark.createDataFrame([(c,) for c in stations],
    ["station_code"]

)
df_silver_m=df_stations.join(df_silver, on="station_code", how="left_anti")
if df_silver_m.count() > 0:
    print(" warning ! Data from at least one station is completely missing !")
    df_silver_m.show()
else:
    print("Data from all five stations are present")

# COMMAND ----------

df_silver.write\
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.stations_silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Daily Gold

# COMMAND ----------

df_gold= spark.table("workspace.default.stations_silver")
df_gold.count()

# COMMAND ----------

from pyspark.sql.functions import to_date

df_gold = df_gold.withColumn(
    "measurement_date", to_date("datetime_start")
)

# COMMAND ----------

from pyspark.sql.functions import avg, min, max, count
df_daily=df_gold.groupBy("station_code", "measurement_date").agg(
    avg("no2_value").alias("avg_no2_concentration"),
    min("no2_value").alias("min_no2_concentration"),
    max("no2_value").alias("max_no2_concentration"),                                                             
    count("*").alias("total_measurements"),
    count("no2_value").alias("total_non_null_values")                                                             
                                                                 )
df_daily.count()

# COMMAND ----------

df_daily = df_daily.withColumn(
    "missing_measurements", df_daily["total_measurements"] - df_daily["total_non_null_values"]
)
df_daily.count()

# COMMAND ----------

df_daily.filter("total_measurements!=24").show()

# COMMAND ----------

df_daily.write\
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.stations_daily_gold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Monthly Gold and reconciliation diagnostics

# COMMAND ----------

from pyspark.sql.functions import trunc
df_gold = df_gold.withColumn(
    "measurement_month", trunc("measurement_date", "month")
)

# COMMAND ----------

from pyspark.sql.functions import avg, min, max, count
df_monthly=df_gold.groupBy("station_code", "measurement_month").agg(
    avg("no2_value").alias("avg_no2_concentration"),
    min("no2_value").alias("min_no2_concentration"),
    max("no2_value").alias("max_no2_concentration"),                                                             
    count("*").alias("total_measurements"),
    count("no2_value").alias("total_non_null_values")              )                                               
df_monthly.count()

# COMMAND ----------

df_monthly = df_monthly.withColumn(
    "missing_measurements", df_monthly["total_measurements"] - df_monthly["total_non_null_values"]
)

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum
for label, frame in [("Daily", df_daily), ("Monthly", df_monthly)]:
    print(label)
    frame.select(*[spark_sum(c).alias(c) for c in ["total_measurements", "total_non_null_values", "missing_measurements"]]).show()
print("Silver rows:", df_gold.count())
print("Silver non-null NO2:", df_gold.filter(df_gold["no2_value"].isNotNull()).count())

# COMMAND ----------

df_monthly.write\
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.stations_monthly_gold")

# COMMAND ----------

for table in ["stations_bronze", "stations_silver", "stations_daily_gold", "stations_monthly_gold"]:
    print(table, spark.table(f"workspace.default.{table}").count())
