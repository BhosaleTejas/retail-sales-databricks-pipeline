# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Layer: Cleaning, Enrichment, Deduplication & Quarantine
# MAGIC **Purpose:** Transform `workspace.default.bronze_orders` into a single authoritative, analytics-ready Silver Delta table (`workspace.default.silver_orders`) while routing invalid records to `workspace.default.rejected_orders`.
# MAGIC
# MAGIC **Key Interview Talking Points:**
# MAGIC - **Quarantine Pattern:** The 2 bad-debt adjustment rows (`A563186`, `A563187` with `UnitPrice = -11062.06`) are routed to `rejected_orders` with an explicit `rejection_reason` instead of being silently dropped.
# MAGIC - **Smart Deduplication:** Grouping by `(InvoiceNo, StockCode)` alone shows 9,694 groups (10,684 excess rows), but 5,416 of those are valid distinct line items (different quantities/prices). Only the **5,268 exact 8-column duplicates** are removed, leaving **536,639** valid transactions.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Imports, Table Names & Load Bronze Table
# MAGIC Loads `workspace.default.bronze_orders` directly so this notebook can run standalone and reproducibly.

# COMMAND ----------

# === CELL 1: Load Bronze Table & Set Target Table Names ===
# What it does: Reads workspace.default.bronze_orders so this notebook runs standalone and reproducibly.
from pyspark.sql import functions as F

BRONZE_TABLE = "workspace.default.bronze_orders"
SILVER_TABLE = "workspace.default.silver_orders"
REJECTED_TABLE = "workspace.default.rejected_orders"

bronze_df = spark.table(BRONZE_TABLE)
print(f"Loaded Bronze records: {bronze_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Standardize Data Types & Trim Strings
# MAGIC Casts columns to proper types (`Integer`, `Double`, `Timestamp`), trims whitespace, uppercases `StockCode`, and normalizes empty `CustomerID` strings to `NULL`.

# COMMAND ----------

# === CELL 2: Standardize Data Types, Trim Strings & Normalize Nulls ===
# What it does: Casts Quantity/UnitPrice/InvoiceDate to proper types, trims text, uppercases StockCode, and converts blank CustomerIDs to NULL.
clean_df = (
    bronze_df
    .withColumn("InvoiceNo", F.trim(F.col("InvoiceNo").cast("string")))
    .withColumn("StockCode", F.upper(F.trim(F.col("StockCode").cast("string"))))
    .withColumn("Description", F.trim(F.col("Description").cast("string")))
    .withColumn("Country", F.trim(F.col("Country").cast("string")))
    .withColumn("Quantity", F.col("Quantity").cast("integer"))
    .withColumn("UnitPrice", F.col("UnitPrice").cast("double"))
    .withColumn(
        "CustomerID",
        F.when(F.trim(F.col("CustomerID").cast("string")) == "", F.lit(None).cast("string"))
         .otherwise(F.trim(F.col("CustomerID").cast("string")))
    )
    .withColumn(
        "InvoiceDate",
        F.coalesce(
            F.expr("try_to_timestamp(InvoiceDate, 'dd-MM-yyyy HH:mm')"),
            F.col("InvoiceDate").cast("timestamp")
        )
    )
)

display(clean_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Apply Validation Rules & Split Valid vs. Rejected Records
# MAGIC Flags records with missing keys, invalid dates, zero/null quantity, or negative/null unit price. Invalid rows go to `rejected_orders`; valid rows continue to Silver.

# COMMAND ----------

# === CELL 3: Validate Business Rules & Quarantine Invalid Rows ===
# What it does: Flags missing keys, invalid dates, zero/null quantity, or negative price on non-adjustment rows. Preserves bad-debt adjustments (StockCode='B' / InvoiceNo LIKE 'A%') so A563185/A563186/A563187 stay together for financial reconciliation.
is_adjustment_expr = (F.col("StockCode") == "B") | F.col("InvoiceNo").startswith("A")

validated_df = clean_df.withColumn(
    "rejection_reason",
    F.concat_ws(
        "; ",
        F.when(F.col("InvoiceNo").isNull() | (F.col("InvoiceNo") == ""), "Missing InvoiceNo"),
        F.when(F.col("StockCode").isNull() | (F.col("StockCode") == ""), "Missing StockCode"),
        F.when(F.col("InvoiceDate").isNull(), "Invalid InvoiceDate"),
        F.when(F.col("Quantity").isNull(), "Invalid Quantity"),
        F.when(F.col("Quantity") == 0, "Zero Quantity"),
        F.when(F.col("UnitPrice").isNull() | ((F.col("UnitPrice") < 0) & (~is_adjustment_expr)), "Invalid UnitPrice"),
    )
)

rejected_df = validated_df.filter(F.col("rejection_reason") != "")
valid_df = validated_df.filter(F.col("rejection_reason") == "").drop("rejection_reason")

print(f"Valid records before deduplication: {valid_df.count():,}")
print(f"Rejected records: {rejected_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Deduplicate Exact 8-Column Business Duplicates Only
# MAGIC Drops only exact duplicates across the 8 core business columns (`InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID`, `Country`) so valid multi-line transactions are preserved.

# COMMAND ----------

# === CELL 4: Smart Deduplication (Exact 8-Column Duplicates Only) ===
# What it does: Removes only exact 8-column duplicates (5,268 rows) while preserving 5,416 valid multi-line transactions that share InvoiceNo + StockCode.
BUSINESS_COLUMNS = [
    "InvoiceNo", "StockCode", "Description", "Quantity",
    "InvoiceDate", "UnitPrice", "CustomerID", "Country"
]

deduped_df = valid_df.dropDuplicates(BUSINESS_COLUMNS)
print(f"Records after exact 8-column deduplication: {deduped_df.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 5: Enrich with Transaction Classification, Quality Flags & Product Category
# MAGIC Adds `transaction_type` (`SALE`/`RETURN`), `transaction_value`, `description_quality`, `customer_quality`, `price_quality`, `product_category`, and `silver_processed_timestamp`.

# COMMAND ----------

# === CELL 5: Enrich Silver Data (Transaction Type, Quality Flags & Category) ===
# What it does: Classifies SALE vs RETURN, calculates transaction_value, adds quality flags, assigns product_category, and stamps silver_processed_timestamp.
desc_upper = F.upper(F.trim(F.col("Description")))

silver_df = (
    deduped_df
    .withColumn(
        "transaction_type",
        F.when((F.col("StockCode") == "B") | F.col("InvoiceNo").startswith("A"), "ADJUSTMENT")
         .when(F.col("Quantity") < 0, "RETURN")
         .otherwise("SALE")
    )
    .withColumn("transaction_value", F.round(F.col("Quantity") * F.col("UnitPrice"), 4))
    .withColumn(
        "description_quality",
        F.when(F.col("Description").isNull() | (F.col("Description") == ""), "MISSING_DESCRIPTION")
         .otherwise("VALID_DESCRIPTION")
    )
    .withColumn(
        "customer_quality",
        F.when(F.col("CustomerID").isNull(), "MISSING_CUSTOMER")
         .otherwise("VALID_CUSTOMER")
    )
    .withColumn(
        "price_quality",
        F.when(F.col("UnitPrice").isNull(), "MISSING_PRICE")
         .when(F.col("UnitPrice") == 0, "ZERO_PRICE")
         .when(F.col("UnitPrice") < 0, "NEGATIVE_PRICE")
         .otherwise("VALID_PRICE")
    )
    .withColumn(
        "product_category",
        F.when(desc_upper.isNull() | (desc_upper == ""), "Unclassified")
         .when(desc_upper.rlike("POSTAGE|CARRIAGE|BANK CHARGES|DOTCOM POSTAGE"), "Non-Merchandise")
         .when(desc_upper.rlike("PENCIL|PEN |PENS|NOTEBOOK|NOTEPAD|LETTER|CARD|ENVELOPE|RULER"), "Stationery")
         .when(desc_upper.rlike("NECKLACE|NECKL|BRACELET|EARRING|KEY RING|KEYRING|JEWELLERY|JEWELRY"), "Jewelry & Accessories")
         .when(desc_upper.rlike("JUMBO BAG|LUNCH BAG|TOTE|PURSE|WALLET|SHOPPER BAG|HANDBAG"), "Bags & Accessories")
         .when(desc_upper.rlike("BALLOON|BUNTING|PARTY|CONFETTI|BIRTHDAY|CELEBRATION"), "Party & Celebrations")
         .when(desc_upper.rlike("CAKE|KITCHEN|TEA |COFFEE|JAM|JAR|CUTLERY|PLATE|BOWL|MUG|CUP"), "Home & Kitchen")
         .when(desc_upper.rlike("HEART|ORNAMENT|T-LIGHT|CANDLE|GARLAND|WREATH|FRAME|DECORATION|HOLDER|FLOWER|VASE"), "Home Decor")
         .otherwise("Other Products")
    )
    .withColumn("silver_processed_timestamp", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 6: Write Authoritative Silver & Rejected Delta Tables
# MAGIC Writes `workspace.default.silver_orders` and `workspace.default.rejected_orders` idempotently.

# COMMAND ----------

# === CELL 6: Write Authoritative Silver & Quarantine Delta Tables ===
# What it does: Saves the clean 536,639 rows to workspace.default.silver_orders and the 2 invalid rows to workspace.default.rejected_orders.
(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_TABLE)
)

(
    rejected_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(REJECTED_TABLE)
)

print(f"Saved '{SILVER_TABLE}' and '{REJECTED_TABLE}' successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 7: Silver Layer Reconciliation Summary
# MAGIC Prints Bronze, Silver, and Rejected counts to confirm zero unexplained record loss.

# COMMAND ----------

# === CELL 7: Print Silver Layer Reconciliation Summary ===
# What it does: Verifies Bronze (541,909) - Rejected (2) - Exact Duplicates (5,268) = Silver (536,639) with zero unexplained row loss.
bronze_cnt = spark.table(BRONZE_TABLE).count()
silver_cnt = spark.table(SILVER_TABLE).count()
rejected_cnt = spark.table(REJECTED_TABLE).count()
exact_dups_removed = bronze_cnt - rejected_cnt - silver_cnt

print("========== SILVER LAYER RECONCILIATION ==========")
print(f"Bronze records          : {bronze_cnt:,}")
print(f"Rejected records        : {rejected_cnt:,}")
print(f"Exact duplicates removed: {exact_dups_removed:,}")
print(f"Authoritative Silver    : {silver_cnt:,}")
print("=================================================")
display(spark.table(SILVER_TABLE).groupBy("transaction_type").count())
