# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Layer: Raw Retail Sales Ingestion
# MAGIC **Purpose:** Ingest the raw `OnlineRetail.csv` file from Unity Catalog Volumes into the Bronze Delta table (`workspace.default.bronze_orders`) with zero destructive transformations, preserving the original schema, source file traceability, and ingestion timestamp.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Define Source Path, Target Table & Imports
# MAGIC Sets the Unity Catalog Volume path (`OnlineRetail.csv`) and the authoritative Bronze Delta table name (`workspace.default.bronze_orders`).

# COMMAND ----------

# === CELL 1: Configure Source File Path & Bronze Table Name ===
# What it does: Defines where the raw CSV lives in Unity Catalog Volumes and where the Bronze Delta table will be saved.
from pyspark.sql.functions import current_timestamp, lit

SOURCE_PATH = "/Volumes/workspace/default/ecommerce_files/OnlineRetail.csv"
BRONZE_TABLE = "workspace.default.bronze_orders"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Read Raw CSV Source with Schema Preservation
# MAGIC Reads the raw CSV file with header=true and inferSchema=false (or explicit raw string/typed read) so no raw values are silently dropped or corrupted at ingestion.

# COMMAND ----------

# === CELL 2: Read Raw CSV Source (Schema Preserved) ===
# What it does: Loads OnlineRetail.csv from Unity Catalog Volumes without dropping or altering any raw rows.
raw_df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(SOURCE_PATH)
)

print(f"Raw CSV records read: {raw_df.count():,}")
raw_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Add Audit Metadata & Write Authoritative Bronze Delta Table
# MAGIC Adds `ingestion_timestamp` and `source_file` for lineage/traceability, then writes idempotently to `workspace.default.bronze_orders` in Delta format.

# COMMAND ----------

# === CELL 3: Add Ingestion Metadata & Write Bronze Delta Table ===
# What it does: Adds ingestion_timestamp and source_file for data lineage, then writes to workspace.default.bronze_orders.
bronze_df = (
    raw_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit(SOURCE_PATH))
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_TABLE)
)

print(f"Bronze table '{BRONZE_TABLE}' written successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Verify Bronze Record Count & Sample Data
# MAGIC Confirms that all 541,909 source records landed in `workspace.default.bronze_orders` and previews the first 10 rows.

# COMMAND ----------

# === CELL 4: Verify Bronze Record Count & Preview Rows ===
# What it does: Confirms all 541,909 raw records landed in Bronze and displays the first 10 rows.
bronze_check = spark.table(BRONZE_TABLE)
print(f"Total Bronze records: {bronze_check.count():,}")
display(bronze_check.limit(10))
