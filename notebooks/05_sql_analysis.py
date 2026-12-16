# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - SQL Business Analytics & Interview Queries
# MAGIC **Purpose:** Clean, interview-ready SQL queries over the authoritative Gold Delta tables answering Sales, Product, Customer, Geographic, Transaction, and Reconciliation questions.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Executive Sales & Return Overview (`gold_overall_kpis`)
# MAGIC Shows total gross sales, return value, net revenue, total orders, AOV, return rate, and active customers.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 1: Executive Sales & Return Overview ===
# MAGIC -- What it does: Queries gold_overall_kpis for gross sales, return value, net revenue, AOV, return rate, and active customers.
# MAGIC SELECT
# MAGIC   total_records,
# MAGIC   total_orders,
# MAGIC   sale_orders,
# MAGIC   return_orders,
# MAGIC   net_quantity,
# MAGIC   gross_sales,
# MAGIC   return_value,
# MAGIC   net_revenue,
# MAGIC   average_order_value,
# MAGIC   return_rate_pct,
# MAGIC   active_customers
# MAGIC FROM workspace.default.gold_overall_kpis;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: Monthly & Yearly Sales Trends (`gold_monthly_kpis`, `gold_yearly_sales`)
# MAGIC Tracks seasonality, monthly revenue growth, and year-over-year performance.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 2: Yearly Sales Trends (2010 vs 2011) ===
# MAGIC -- What it does: Compares order volume, gross sales, returns, net revenue, and active customers across years.
# MAGIC SELECT
# MAGIC   sales_year,
# MAGIC   sale_orders,
# MAGIC   gross_sales,
# MAGIC   return_value,
# MAGIC   net_revenue,
# MAGIC   average_order_value,
# MAGIC   return_rate_pct,
# MAGIC   active_customers
# MAGIC FROM workspace.default.gold_yearly_sales
# MAGIC ORDER BY sales_year;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Top 10 Products by Revenue & Best-Selling by Quantity (`gold_product_analysis`)
# MAGIC Identifies top revenue-generating products with their categories.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 3: Top 10 Products by Net Revenue ===
# MAGIC -- What it does: Lists the top 10 revenue-generating products with their category, net quantity, and return value.
# MAGIC SELECT
# MAGIC   StockCode,
# MAGIC   product_description,
# MAGIC   product_category,
# MAGIC   net_quantity,
# MAGIC   gross_sales,
# MAGIC   return_value,
# MAGIC   net_revenue
# MAGIC FROM workspace.default.gold_product_analysis
# MAGIC ORDER BY net_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Customer Segmentation & Repeat Customer Analysis (`gold_customer_analysis`)
# MAGIC Summarizes customer count, repeat-buyer share, and revenue contribution by customer segment.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 4: Customer Segmentation & Repeat Buyer Analysis ===
# MAGIC -- What it does: Summarizes customer count, repeat-buyer count, total net revenue, and average LTV per customer segment.
# MAGIC SELECT
# MAGIC   customer_segment,
# MAGIC   COUNT(*) AS customer_count,
# MAGIC   SUM(CASE WHEN is_repeat_customer THEN 1 ELSE 0 END) AS repeat_customers,
# MAGIC   ROUND(SUM(net_revenue), 2) AS segment_net_revenue,
# MAGIC   ROUND(AVG(net_revenue), 2) AS avg_customer_ltv
# MAGIC FROM workspace.default.gold_customer_analysis
# MAGIC GROUP BY customer_segment
# MAGIC ORDER BY segment_net_revenue DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 5: Top 10 Countries by Revenue & Customer Distribution (`gold_country_sales`)
# MAGIC Shows top-performing countries by net revenue, order count, and unique customers.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 5: Top 10 Countries by Revenue & Customer Distribution ===
# MAGIC -- What it does: Shows top-performing countries ranked by net revenue along with unique customer and order counts.
# MAGIC SELECT
# MAGIC   Country,
# MAGIC   unique_customers,
# MAGIC   total_orders,
# MAGIC   net_quantity,
# MAGIC   gross_sales,
# MAGIC   return_value,
# MAGIC   net_revenue
# MAGIC FROM workspace.default.gold_country_sales
# MAGIC ORDER BY net_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 6: End-to-End Pipeline Reconciliation (`gold_data_reconciliation`)
# MAGIC Displays record counts and net revenue across Bronze, Quarantine, Silver, and Gold layers.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- === CELL 6: End-to-End Pipeline Reconciliation ===
# MAGIC -- What it does: Displays record counts and net revenue across Bronze, Quarantine, Silver, and Gold layers.
# MAGIC SELECT layer, record_count, net_revenue
# MAGIC FROM workspace.default.gold_data_reconciliation
# MAGIC ORDER BY layer;
