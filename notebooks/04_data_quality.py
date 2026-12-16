# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Data Quality & Pipeline Reconciliation Suite
# MAGIC **Purpose:** Reusable validation checks across Bronze, Silver, and Gold tables (schema, nulls, duplicates, business rules, and end-to-end revenue/record reconciliation).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Load Authoritative Tables & Run Schema / Null Checks
# MAGIC Verifies that required columns exist and key business columns in `silver_orders` contain zero nulls.

# COMMAND ----------

# === CELL 1: Schema, Null & Business-Rule Validation on Silver ===
# What it does: Asserts that silver_orders has all required columns and zero nulls/invalid values in InvoiceNo, StockCode, InvoiceDate, Quantity, and UnitPrice.
from pyspark.sql import functions as F

bronze_df = spark.table("workspace.default.bronze_orders")
silver_df = spark.table("workspace.default.silver_orders")
rejected_df = spark.table("workspace.default.rejected_orders")

required_silver_cols = {
    "InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate",
    "UnitPrice", "CustomerID", "Country", "transaction_type",
    "transaction_value", "product_category", "silver_processed_timestamp"
}
missing_cols = required_silver_cols - set(silver_df.columns)
assert not missing_cols, f"Missing columns in silver_orders: {missing_cols}"

null_checks = silver_df.agg(
    F.sum(F.when(F.col("InvoiceNo").isNull(), 1).otherwise(0)).alias("null_invoice"),
    F.sum(F.when(F.col("StockCode").isNull(), 1).otherwise(0)).alias("null_stockcode"),
    F.sum(F.when(F.col("InvoiceDate").isNull(), 1).otherwise(0)).alias("null_date"),
    F.sum(F.when(F.col("Quantity").isNull() | (F.col("Quantity") == 0), 1).otherwise(0)).alias("invalid_qty"),
    F.sum(F.when(F.col("UnitPrice").isNull() | ((F.col("UnitPrice") < 0) & (F.col("transaction_type") != "ADJUSTMENT")), 1).otherwise(0)).alias("invalid_price"),
).first()

assert null_checks["null_invoice"] == 0, f"Found null InvoiceNo: {null_checks['null_invoice']}"
assert null_checks["null_stockcode"] == 0, f"Found null StockCode: {null_checks['null_stockcode']}"
assert null_checks["null_date"] == 0, f"Found null InvoiceDate: {null_checks['null_date']}"
assert null_checks["invalid_qty"] == 0, f"Found invalid Quantity: {null_checks['invalid_qty']}"
assert null_checks["invalid_price"] == 0, f"Found invalid UnitPrice: {null_checks['invalid_price']}"
print("PASS: Schema and null/business-rule checks passed on silver_orders.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Exact Duplicate Validation on Silver & Product Gold
# MAGIC Confirms zero exact 8-column duplicates remain in `silver_orders` and zero duplicate `StockCode` rows exist in `gold_product_analysis`.

# COMMAND ----------

# === CELL 2: Exact Duplicate Validation (Silver & Gold Product) ===
# What it does: Asserts zero exact 8-column duplicates remain in silver_orders and zero duplicate StockCodes exist in gold_product_analysis.
BUSINESS_COLUMNS = [
    "InvoiceNo", "StockCode", "Description", "Quantity",
    "InvoiceDate", "UnitPrice", "CustomerID", "Country"
]
exact_dups = silver_df.groupBy(*BUSINESS_COLUMNS).count().filter(F.col("count") > 1).count()
assert exact_dups == 0, f"Found {exact_dups} exact duplicate groups in silver_orders!"

prod_df = spark.table("workspace.default.gold_product_analysis")
prod_dups = prod_df.groupBy("StockCode").count().filter(F.col("count") > 1).count()
assert prod_dups == 0, f"Found {prod_dups} duplicate StockCodes in gold_product_analysis!"

print("PASS: Duplicate validation passed for Silver and Gold Product tables.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: End-to-End Silver-to-Gold Record & Revenue Reconciliation
# MAGIC Asserts that `gold_overall_kpis`, `gold_country_sales`, `gold_category_analysis`, and `gold_customer_reconciliation` all reconcile exactly to `silver_orders`.

# COMMAND ----------

# === CELL 3: End-to-End Silver-to-Gold Record & Revenue Reconciliation ===
# What it does: Asserts that all authoritative Gold tables match silver_orders in both total record count (536,639) and net revenue (9,748,131.07).
silver_tot = silver_df.agg(
    F.count("*").alias("cnt"),
    F.round(F.sum("transaction_value"), 2).alias("rev")
).first()

gold_tables_to_check = [
    ("gold_overall_kpis", "total_records", "net_revenue"),
    ("gold_country_sales", "total_records", "net_revenue"),
    ("gold_category_analysis", "total_records", "net_revenue"),
    ("gold_customer_reconciliation", "total_records", "net_revenue"),
    ("gold_monthly_kpis", "total_records", "net_revenue"),
    ("gold_yearly_sales", "total_records", "net_revenue"),
]

for tbl, cnt_col, rev_col in gold_tables_to_check:
    row = spark.table(f"workspace.default.{tbl}").agg(
        F.sum(cnt_col).alias("cnt"),
        F.round(F.sum(rev_col), 2).alias("rev")
    ).first()
    assert row["cnt"] == silver_tot["cnt"], f"{tbl} count {row['cnt']} != Silver {silver_tot['cnt']}"
    assert abs(float(row["rev"]) - float(silver_tot["rev"])) <= 0.05, f"{tbl} rev {row['rev']} != Silver {silver_tot['rev']}"
    print(f"PASS: {tbl} reconciled (records={row['cnt']:,}, net_revenue={row['rev']:,.2f})")
