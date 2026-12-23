# Databricks notebook source
# MAGIC %md
# MAGIC # Historical Bronze initialization (2025)
# MAGIC Run once in a new workspace, then run 02_daily_pipeline. Never overwrites existing Bronze.
# COMMAND ----------
import requests

url = "https://luftdaten.umweltbundesamt.de/api-proxy/measures/json"
from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.functions import to_timestamp

table = "workspace.default.stations_bronze"
if spark.catalog.tableExists(table):
    raise RuntimeError("Bronze already exists; initialization is not required")
# COMMAND ----------
params={"station":	"DEBE010",
"component":	5,	
"scope":	2,	
"date_from":	"2025-01-01",
"date_to":	"2025-12-31",
"time_from":	1,
"time_to":	24}
stations=["DEBE010","DEBE065","DEBE068", "DEBE069", "DEBE056"]
list1=[]
for station in stations:
    params["station"]=station
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    measurements=response.json()
    raw_measurements=measurements["data"]
    values=raw_measurements.items()
    for value in values:
        station_number, details=value
        for detail in details.items():
            start_time, numbers=detail
            list1.append([station, station_number, start_time, numbers[2]])
print(len(list1))
# COMMAND ----------
schema = StructType([StructField("station_code", StringType()), StructField("station_id", StringType()), StructField("datetime_start", StringType()), StructField("no2_value", LongType())])
df_bronze = spark.createDataFrame(list1, schema=schema)
if df_bronze.filter("station_code IS NULL OR datetime_start IS NULL").count() or df_bronze.filter(to_timestamp("datetime_start").isNull()).count():
    raise ValueError("Invalid measurement keys")
if df_bronze.groupBy("station_code", "datetime_start").count().filter("count > 1").count():
    raise ValueError("Duplicate measurement keys")
counts = {row.station_code: row["count"] for row in df_bronze.groupBy("station_code").count().collect()}
if counts != {station: 8760 for station in stations}:
    raise ValueError(f"Unexpected historical record counts: {counts}")
df_bronze.write.format("delta").mode("errorifexists").saveAsTable(table)
print("Historical Bronze initialized:", df_bronze.count())
