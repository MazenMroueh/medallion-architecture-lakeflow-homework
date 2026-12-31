# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "yfinance",
# ]
# ///
# Databricks notebook source

# ==========================================
# BRONZE: CSV Stock Data Ingestion
# ==========================================

import sys
import uuid

from pyspark.sql import functions as F

# Import shared functions
sys.path.insert(
    0,
    "/Workspace/Users/mazen_mroueh@outlook.com/golden_cross"
)

from common import RAW_SCHEMA, qualified


# ==========================================
# 1. PIPELINE PARAMETERS
# ==========================================

for name, default in [
    ("catalog", "workspace"),
    ("schema", "default"),
    ("prefix", "gc_mazen_01"),
    ("start", "2023-01-01"),
    ("end", "2026-01-01")
]:
    dbutils.widgets.text(name, default)


catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
prefix = dbutils.widgets.get("prefix")
start = dbutils.widgets.get("start")
end = dbutils.widgets.get("end")


# ==========================================
# 2. FIX CATALOG CONFIGURATION
# ==========================================

# Override any previously saved catalog value
catalog = "workspace"

print("Catalog:", catalog)
print("Schema:", schema)
print("Prefix:", prefix)
print("Start:", start)
print("End:", end)


# ==========================================
# 3. GENERATE BATCH ID
# ==========================================

batch_id = str(uuid.uuid4())

print("Bronze Batch ID:", batch_id)


# ==========================================
# 4. CSV STORAGE LOCATION
# ==========================================

volume_path = (
    f"/Volumes/{catalog}/{schema}/stock_data"
)

print("Reading CSV files from:", volume_path)


# ==========================================
# 5. READ CSV FILES
# ==========================================

symbols = ["AAPL", "MSFT", "NVDA"]

dataframes = []

for symbol in symbols:

    file_path = f"{volume_path}/{symbol}.csv"

    print("Reading:", file_path)

    csv_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(file_path)
    )

    # Normalize column names
    column_map = {
        col.lower().strip().replace(" ", "_"): col
        for col in csv_df.columns
    }

    required_columns = [
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in column_map
    ]

    if missing_columns:
        raise ValueError(
            f"{symbol}: Missing columns "
            f"{missing_columns}. "
            f"Available columns: {csv_df.columns}"
        )

    # Convert to Bronze schema
    stock_df = csv_df.select(

        F.lit("pubmarks").alias("source"),

        F.lit(symbol).alias("symbol"),

        F.lit("1d").alias("bar_interval"),

        F.to_date(
            F.col(f"`{column_map['date']}`")
        ).alias("bar_date"),

        F.col(
            f"`{column_map['open']}`"
        ).cast("double").alias("open"),

        F.col(
            f"`{column_map['high']}`"
        ).cast("double").alias("high"),

        F.col(
            f"`{column_map['low']}`"
        ).cast("double").alias("low"),

        F.col(
            f"`{column_map['close']}`"
        ).cast("double").alias("close"),

        F.col(
            f"`{column_map['volume']}`"
        ).cast("double").alias("volume"),

        F.lit(batch_id).alias("batch_id"),

        F.current_timestamp().alias("ingested_at")

    )

    # Filter selected date range
    stock_df = stock_df.filter(
        (F.col("bar_date") >= F.lit(start)) &
        (F.col("bar_date") < F.lit(end))
    )

    # Count records
    row_count = stock_df.count()

    print(
        f"{symbol}: {row_count} records loaded"
    )

    if row_count < 201:
        raise ValueError(
            f"{symbol} has only {row_count} bars. "
            "At least 201 daily bars are required."
        )

    dataframes.append(stock_df)


# ==========================================
# 6. COMBINE STOCK DATA
# ==========================================

bronze_df = dataframes[0]

for df in dataframes[1:]:
    bronze_df = bronze_df.unionByName(df)


# Match the expected Bronze schema
bronze_df = bronze_df.select(
    *RAW_SCHEMA.fieldNames()
)


# ==========================================
# 7. CREATE BRONZE TABLE
# ==========================================

bronze_table = qualified(
    catalog,
    schema,
    prefix,
    "bronze"
)

print("Writing Bronze table:", bronze_table)


# ==========================================
# 8. SAVE TO DELTA
# ==========================================

(
    bronze_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(bronze_table)
)


# ==========================================
# 9. VERIFY BRONZE OUTPUT
# ==========================================

total_rows = bronze_df.count()

print("================================")
print("BRONZE INGESTION COMPLETED")
print("================================")

print("Batch ID:", batch_id)
print("Total Rows:", total_rows)
print("Table:", bronze_table)

bronze_df.groupBy("symbol").count().show()


# ==========================================
# 10. RETURN BATCH ID
# ==========================================

dbutils.notebook.exit(batch_id)
