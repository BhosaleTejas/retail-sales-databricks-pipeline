# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Layer: Authoritative Business Aggregations & Reconciliation
# MAGIC **Purpose:** Build all authoritative Gold Delta tables from `workspace.default.silver_orders` using consistent business definitions (clearly separating `gross_sales`, `return_value`, and `net_revenue`).
# MAGIC
# MAGIC **Gold Tables Produced:**
# MAGIC 1. `gold_overall_kpis` — Executive KPIs
# MAGIC 2. `gold_daily_sales` — Daily sales & return trends
# MAGIC 3. `gold_monthly_kpis` — Monthly sales, AOV, return rate & active customers
# MAGIC 4. `gold_yearly_sales` — Yearly sales trends
# MAGIC 5. `gold_category_analysis` — Product category performance
# MAGIC 6. `gold_product_analysis` — Product performance (deduplicated by `StockCode`)
# MAGIC 7. `gold_customer_analysis` — Customer lifetime value, frequency, repeat flag & segmentation
# MAGIC 8. `gold_customer_reconciliation` — Identified vs. Unidentified customer revenue split
# MAGIC 9. `gold_country_sales` — Geographic revenue, orders & customer distribution
# MAGIC 10. `gold_invoice_analysis` — Invoice-level transaction summary
# MAGIC 11. `gold_data_reconciliation` — Bronze → Silver → Gold reconciliation & duplicate impact

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Imports, Helper Aggregation & Load Authoritative Silver Table
# MAGIC Defines a reusable `agg_sales_metrics()` helper so gross sales, return value, net revenue, and order counts use one consistent formula across all Gold tables.

# COMMAND ----------

# === CELL 1: Load Silver Table & Define Standardized KPI Helper ===
# What it does: Loads workspace.default.silver_orders and defines agg_sales_metrics() so gross_sales, return_value, net_revenue, and AOV are calculated identically in every Gold table.
from pyspark.sql import functions as F

BRONZE_TABLE = "workspace.default.bronze_orders"
SILVER_TABLE = "workspace.default.silver_orders"
REJECTED_TABLE = "workspace.default.rejected_orders"

silver_df = (
    spark.table(SILVER_TABLE)
    .withColumn("sales_date", F.to_date("InvoiceDate"))
    .withColumn("sales_month", F.date_format("InvoiceDate", "yyyy-MM"))
    .withColumn("sales_year", F.year("InvoiceDate"))
    .withColumn("line_amount", F.col("Quantity") * F.col("UnitPrice"))
)

def agg_sales_metrics(grouped_df):
    """Apply standardized gross/return/net revenue and order metrics."""
    return (
        grouped_df.agg(
            F.count("*").alias("total_records"),
            F.countDistinct(F.when(F.col("transaction_type") == "SALE", F.col("InvoiceNo"))).alias("sale_orders"),
            F.countDistinct(F.when(F.col("transaction_type") == "RETURN", F.col("InvoiceNo"))).alias("return_orders"),
            F.countDistinct("InvoiceNo").alias("total_orders"),
            F.sum(F.when(F.col("transaction_type") == "SALE", F.col("Quantity")).otherwise(0)).alias("gross_quantity_sold"),
            F.sum(F.when(F.col("transaction_type") == "RETURN", F.abs(F.col("Quantity"))).otherwise(0)).alias("return_quantity"),
            F.sum("Quantity").alias("net_quantity"),
            F.round(F.sum(F.when(F.col("transaction_type") == "SALE", F.col("line_amount")).otherwise(0)), 2).alias("gross_sales"),
            F.round(F.sum(F.when(F.col("transaction_type") == "RETURN", F.abs(F.col("line_amount"))).otherwise(0)), 2).alias("return_value"),
            F.round(F.sum(F.when(F.col("transaction_type") == "ADJUSTMENT", F.col("line_amount")).otherwise(0)), 2).alias("adjustment_amount"),
            F.round(F.sum("line_amount"), 2).alias("net_revenue"),
        )
        .withColumn(
            "average_order_value",
            F.round(F.when(F.col("sale_orders") > 0, F.col("gross_sales") / F.col("sale_orders")).otherwise(0.0), 2)
        )
        .withColumn(
            "return_rate_pct",
            F.round(F.when(F.col("gross_sales") > 0, (F.col("return_value") / F.col("gross_sales")) * 100).otherwise(0.0), 2)
        )
    )

print(f"Loaded Silver records: {silver_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Build `gold_overall_kpis` (Executive KPI Summary)
# MAGIC Computes overall gross sales, returns, net revenue, total orders, AOV, return rate, and active customers.

# COMMAND ----------

# === CELL 2: Build gold_overall_kpis (Executive Summary) ===
# What it does: Computes overall business KPIs (gross sales, returns, net revenue, total orders, AOV, return rate, and active customers).
active_customers_df = (
    silver_df.filter((F.col("transaction_type") == "SALE") & F.col("CustomerID").isNotNull())
    .agg(F.countDistinct("CustomerID").alias("active_customers"))
)

gold_overall_kpis = agg_sales_metrics(silver_df.groupBy()).crossJoin(active_customers_df)

gold_overall_kpis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_overall_kpis")
display(gold_overall_kpis)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Build Time-Series Gold Tables (`gold_daily_sales`, `gold_monthly_kpis`, `gold_yearly_sales`)
# MAGIC Creates daily, monthly, and yearly trend tables with consistent gross, return, net, AOV, and active-customer metrics.

# COMMAND ----------

# === CELL 3: Build Time-Series Gold Tables (Daily, Monthly & Yearly) ===
# What it does: Creates gold_daily_sales, gold_monthly_kpis, and gold_yearly_sales to track revenue, returns, and active customers over time.
# 3a. Daily Sales
gold_daily_sales = agg_sales_metrics(silver_df.groupBy("sales_date")).orderBy("sales_date")
gold_daily_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_daily_sales")

# 3b. Monthly KPIs
monthly_active_cust = (
    silver_df.filter((F.col("transaction_type") == "SALE") & F.col("CustomerID").isNotNull())
    .groupBy("sales_month")
    .agg(F.countDistinct("CustomerID").alias("active_customers"))
)
gold_monthly_kpis = (
    agg_sales_metrics(silver_df.groupBy("sales_month"))
    .join(monthly_active_cust, on="sales_month", how="left")
    .fillna({"active_customers": 0})
    .orderBy("sales_month")
)
gold_monthly_kpis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_monthly_kpis")

# 3c. Yearly Sales
yearly_active_cust = (
    silver_df.filter((F.col("transaction_type") == "SALE") & F.col("CustomerID").isNotNull())
    .groupBy("sales_year")
    .agg(F.countDistinct("CustomerID").alias("active_customers"))
)
gold_yearly_sales = (
    agg_sales_metrics(silver_df.groupBy("sales_year"))
    .join(yearly_active_cust, on="sales_year", how="left")
    .fillna({"active_customers": 0})
    .orderBy("sales_year")
)
gold_yearly_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_yearly_sales")

print("Time-series Gold tables created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Build Product & Category Gold Tables (`gold_category_analysis`, `gold_product_analysis`)
# MAGIC Aggregates performance by `product_category` and by canonical `StockCode` (preventing fan-out from minor description variations).

# COMMAND ----------

# === CELL 4: Build Product & Category Gold Tables ===
# What it does: Creates gold_category_analysis (9 categories) and gold_product_analysis (1 row per StockCode, preventing description fan-out).
# 4a. Category Analysis
gold_category_analysis = (
    agg_sales_metrics(silver_df.groupBy("product_category"))
    .join(
        silver_df.groupBy("product_category").agg(F.countDistinct("StockCode").alias("unique_products")),
        on="product_category",
        how="left"
    )
    .orderBy(F.desc("net_revenue"))
)
gold_category_analysis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_category_analysis")

# 4b. Product Analysis (1 row per StockCode)
product_meta = (
    silver_df.groupBy("StockCode")
    .agg(
        F.first("Description", ignorenulls=True).alias("product_description"),
        F.first("product_category", ignorenulls=True).alias("product_category")
    )
)
gold_product_analysis = (
    agg_sales_metrics(silver_df.groupBy("StockCode"))
    .join(product_meta, on="StockCode", how="left")
    .orderBy(F.desc("net_revenue"))
)
gold_product_analysis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_product_analysis")

print("Product & Category Gold tables created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 5: Build Customer Gold Tables (`gold_customer_analysis`, `gold_customer_reconciliation`)
# MAGIC Calculates customer lifetime revenue, purchase frequency, repeat-customer flag, and value segmentation, plus Identified vs. Unidentified customer reconciliation.

# COMMAND ----------

# === CELL 5: Build Customer Gold Tables (LTV, Segmentation & Reconciliation) ===
# What it does: Creates gold_customer_analysis (lifetime value, repeat-buyer flag, VIP/Loyal/Standard segments) and gold_customer_reconciliation (Identified vs Unidentified customers).
# 5a. Customer Analysis (Identified Customers)
customer_base = silver_df.filter(F.col("CustomerID").isNotNull())
customer_dates = (
    customer_base.groupBy("CustomerID")
    .agg(
        F.min("sales_date").alias("first_purchase_date"),
        F.max("sales_date").alias("last_purchase_date"),
        F.first("Country", ignorenulls=True).alias("primary_country")
    )
)

gold_customer_analysis = (
    agg_sales_metrics(customer_base.groupBy("CustomerID"))
    .join(customer_dates, on="CustomerID", how="left")
    .withColumn("is_repeat_customer", F.col("sale_orders") > 1)
    .withColumn(
        "customer_segment",
        F.when((F.col("net_revenue") >= 5000) | (F.col("sale_orders") >= 10), "VIP / High-Value")
         .when((F.col("net_revenue") >= 1000) | (F.col("sale_orders") >= 3), "Loyal / Mid-Value")
         .when(F.col("net_revenue") > 0, "Standard / Low-Value")
         .otherwise("Net-Return / Inactive")
    )
    .orderBy(F.desc("net_revenue"))
)
gold_customer_analysis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_customer_analysis")

# 5b. Customer Reconciliation (Identified vs. Unidentified)
gold_customer_reconciliation = (
    agg_sales_metrics(
        silver_df.withColumn(
            "customer_type",
            F.when(F.col("CustomerID").isNotNull(), "Identified Customer").otherwise("Unidentified Customer")
        ).groupBy("customer_type")
    )
)
gold_customer_reconciliation.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_customer_reconciliation")

print("Customer Gold tables created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 6: Build Geographic & Invoice Gold Tables (`gold_country_sales`, `gold_invoice_analysis`)
# MAGIC Computes country-wise revenue, orders, and unique customer distribution, plus invoice-level summaries.

# COMMAND ----------

# === CELL 6: Build Geographic & Invoice Gold Tables ===
# What it does: Creates gold_country_sales (revenue, orders, and unique customer distribution by country) and gold_invoice_analysis (invoice-level summary).
# 6a. Country Sales (with unique customer distribution)
country_customers = (
    silver_df.filter(F.col("CustomerID").isNotNull())
    .groupBy("Country")
    .agg(F.countDistinct("CustomerID").alias("unique_customers"))
)
gold_country_sales = (
    agg_sales_metrics(silver_df.groupBy("Country"))
    .join(country_customers, on="Country", how="left")
    .fillna({"unique_customers": 0})
    .orderBy(F.desc("net_revenue"))
)
gold_country_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_country_sales")

# 6b. Invoice Analysis
gold_invoice_analysis = (
    agg_sales_metrics(silver_df.groupBy("InvoiceNo", "Country", "CustomerID", "sales_date"))
    .orderBy(F.desc("net_revenue"))
)
gold_invoice_analysis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_invoice_analysis")

print("Country & Invoice Gold tables created successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 7: Build `gold_data_reconciliation` (Bronze → Silver → Gold Audit Trail)
# MAGIC Records exact row counts and net revenue across Bronze, Rejected, Silver, and Gold layers for automated reconciliation.

# COMMAND ----------

# === CELL 7: Build gold_data_reconciliation (End-to-End Audit Trail) ===
# What it does: Records row counts and net revenue across Bronze, Quarantine, Silver, and Gold layers to prove 100% reconciliation.
bronze_stats = spark.table(BRONZE_TABLE).agg(
    F.count("*").alias("record_count"),
    F.round(F.sum(F.col("Quantity") * F.col("UnitPrice")), 2).alias("net_revenue")
).withColumn("layer", F.lit("1_Bronze (bronze_orders)"))

rejected_stats = spark.table(REJECTED_TABLE).agg(
    F.count("*").alias("record_count"),
    F.round(F.sum(F.col("Quantity") * F.col("UnitPrice")), 2).alias("net_revenue")
).withColumn("layer", F.lit("2_Quarantine (rejected_orders)"))

silver_stats = spark.table(SILVER_TABLE).agg(
    F.count("*").alias("record_count"),
    F.round(F.sum("transaction_value"), 2).alias("net_revenue")
).withColumn("layer", F.lit("3_Silver (silver_orders)"))

gold_overall_stats = spark.table("workspace.default.gold_overall_kpis").select(
    F.col("total_records").alias("record_count"),
    F.col("net_revenue"),
    F.lit("4_Gold (gold_overall_kpis)").alias("layer")
)

gold_country_stats = spark.table("workspace.default.gold_country_sales").agg(
    F.sum("total_records").alias("record_count"),
    F.round(F.sum("net_revenue"), 2).alias("net_revenue")
).withColumn("layer", F.lit("4_Gold (gold_country_sales)"))

gold_data_reconciliation = (
    bronze_stats.select("layer", "record_count", "net_revenue")
    .unionByName(rejected_stats.select("layer", "record_count", "net_revenue"))
    .unionByName(silver_stats.select("layer", "record_count", "net_revenue"))
    .unionByName(gold_overall_stats.select("layer", "record_count", "net_revenue"))
    .unionByName(gold_country_stats.select("layer", "record_count", "net_revenue"))
    .orderBy("layer")
)

gold_data_reconciliation.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.default.gold_data_reconciliation")
display(gold_data_reconciliation)
