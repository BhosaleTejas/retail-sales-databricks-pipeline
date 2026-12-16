# End-to-End Retail Sales Data Engineering Pipeline (Databricks Free Edition)

An end-to-end Medallion Architecture (**Bronze → Silver → Gold**) data engineering pipeline built with **PySpark**, **Spark SQL**, and **Delta Lake** on **Databricks Free Edition** (Unity Catalog), with zero Azure infrastructure dependencies.

---

## Architecture

```
Source Data (OnlineRetail.csv in Unity Catalog Volume)
   │  /Volumes/workspace/default/ecommerce_files/OnlineRetail.csv
   ▼
Bronze Layer (`workspace.default.bronze_orders`)
   │  541,909 raw rows • Original schema preserved • ingestion_timestamp & source_file
   ▼
Silver Layer (`workspace.default.silver_orders` + `workspace.default.rejected_orders`)
   │  • Type standardization & whitespace/null normalization
   │  • Quarantine of 2 invalid bad-debt rows (`A563186`, `A563187`) → `rejected_orders`
   │  • Exact 8-column deduplication (removes 5,268 exact duplicates; preserves 5,416 valid multi-line rows)
   │  • Enrichment: `transaction_type` (SALE/RETURN), `transaction_value`, quality flags, `product_category`
   │  536,639 authoritative clean rows
   ▼
Gold Layer (11 Authoritative Business Tables)
   │  • Consistent `gross_sales`, `return_value`, `net_revenue`, `average_order_value`, `return_rate_pct`
   │  • Sales, Product, Category, Customer, Geographic, Invoice & Reconciliation models
   ▼
Analytics & Data Quality (`04_data_quality.py` + `05_sql_analysis.py`)
```

---

## Project Structure

```text
Retail_Sales_Databricks_Pipeline/
├── notebooks/
│   ├── 01_bronze_ingestion.py       # Raw CSV → bronze_orders (with cell headlines)
│   ├── 02_silver_transformation.py  # Cleaning, quarantine, smart dedup → silver_orders
│   ├── 03_gold_modelling.py         # 11 authoritative Gold Delta tables
│   ├── 04_data_quality.py           # Schema, null, duplicate & revenue reconciliation checks
│   └── 05_sql_analysis.py           # Interview-ready SQL business analytics queries
├── src/
│   └── retail_pipeline/
│       ├── __init__.py
│       └── transformations.py       # Reusable Python business-rule helpers
├── tests/
│   └── test_transformations.py      # PyTest unit tests for business rules
└── README.md
```

---

## Authoritative Table Dictionary (`workspace.default`)

| Layer | Table Name | Grain | Description |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze_orders` | Raw line item | Raw `OnlineRetail.csv` ingestion (541,909 rows) + `ingestion_timestamp` |
| **Quarantine** | `rejected_orders` | Invalid line item | Rejected records with `rejection_reason` (2 bad-debt rows: `A563186`, `A563187`) |
| **Silver** | `silver_orders` | Validated line item | Single authoritative Silver table (536,639 rows) with quality flags & `product_category` |
| **Gold** | `gold_overall_kpis` | 1 row (overall) | Executive KPIs: gross sales, returns, net revenue, orders, AOV, return rate, active customers |
| **Gold** | `gold_daily_sales` | 1 row per `sales_date` | Daily sales, returns, net revenue, and order counts |
| **Gold** | `gold_monthly_kpis` | 1 row per `sales_month` | Monthly trends, AOV, return rate, and active customers |
| **Gold** | `gold_yearly_sales` | 1 row per `sales_year` | Yearly sales trends (2010 vs. 2011) |
| **Gold** | `gold_category_analysis` | 1 row per `product_category` | Category revenue, returns, net quantity, and unique product count |
| **Gold** | `gold_product_analysis` | 1 row per `StockCode` | Canonical product metrics without description-variant fan-out |
| **Gold** | `gold_customer_analysis` | 1 row per `CustomerID` | Customer LTV, purchase frequency, `is_repeat_customer`, and `customer_segment` |
| **Gold** | `gold_customer_reconciliation` | 2 rows | Identified vs. Unidentified (`CustomerID IS NULL`) revenue & volume split |
| **Gold** | `gold_country_sales` | 1 row per `Country` | Geographic revenue, orders, quantity, and `unique_customers` |
| **Gold** | `gold_invoice_analysis` | 1 row per `InvoiceNo` | Invoice-level revenue, quantity, customer, and country summary |
| **Gold** | `gold_data_reconciliation` | 1 row per layer check | End-to-end Bronze → Quarantine → Silver → Gold record & revenue audit trail |

---

## Business Metric Definitions

- **Transaction Classification:** `RETURN` when `Quantity < 0`; `SALE` when `Quantity > 0`.
- **Gross Sales:** $\sum (\text{Quantity} \times \text{UnitPrice})$ for `SALE` transactions.
- **Return Value:** $\sum |\text{Quantity} \times \text{UnitPrice}|$ for `RETURN` transactions.
- **Net Revenue:** $\text{Gross Sales} - \text{Return Value}$ (equals $\sum (\text{Quantity} \times \text{UnitPrice})$ across all valid rows).
- **Average Order Value (AOV):** $\text{Gross Sales} / \text{Distinct Sale Orders}$.
- **Return Rate (%):** $(\text{Return Value} / \text{Gross Sales}) \times 100$.

---

## Data Quality & Duplicate Resolution

1. **Two-Record Discrepancy (`rejected_orders`):**
   - `InvoiceNo = A563186` and `A563187` (`StockCode = B`, `Description = "Adjust bad debt"`, `UnitPrice = -11062.06`) fail `UnitPrice >= 0` and are quarantined in `rejected_orders`.
2. **Duplicate Analysis (`9,694` vs `4,879` groups):**
   - Grouping by `(InvoiceNo, StockCode)` alone flags **9,694 groups** (**20,378 rows**, **10,684 excess rows**).
   - Grouping by all **8 business columns** identifies **4,879 exact duplicate groups** (**10,147 rows**, **5,268 excess rows**).
   - Only the **5,268 exact duplicates** are removed (`541,909 − 2 − 5,268 = 536,639`), preserving the **5,416 non-identical** multi-line business transactions.

---

## Execution Instructions

### 1. Run Local Unit Tests
```powershell
python -m pytest tests -v
```

### 2. Run Databricks Pipeline (in order)
In Databricks Workspace (`/Users/bhosaletejas005@gmail.com/ecommerce_data_engineering`):
1. Run `01_bronze_ingestion`
2. Run `02_silver_transformation`
3. Run `03_gold_modelling`
4. Run `04_data_quality` (verifies all assertions pass)
5. Run `05_sql_analysis` (for reporting & interview walkthroughs)

Or trigger the saved **Workflow Job** (`Retail_Sales_Medallion_Pipeline`) in Databricks **Workflows → Jobs**.

### 3. Connect Power BI Desktop (Optional)
In Power BI Desktop:
1. Click **Get Data → Azure → Azure Databricks** (or **Databricks**).
2. Enter **Server Hostname:** `dbc-889907f9-2ba1.cloud.databricks.com`
3. Enter **HTTP Path:** `/sql/1.0/warehouses/0bffa3c1286874b4`
4. Sign in via **OAuth / Databricks account** (or Personal Access Token).
5. Select catalog `workspace` → schema `default` → load the `gold_*` tables (`gold_overall_kpis`, `gold_monthly_kpis`, `gold_category_analysis`, `gold_country_sales`, `gold_customer_analysis`, `gold_product_analysis`).

---

## Known Limitations
- **Unidentified Customers:** 135,035 rows (~25.2% of transactions) have `CustomerID IS NULL` in the raw UCI Online Retail dataset; these are included in overall/country/product/category totals and explicitly tracked in `gold_customer_reconciliation`, while excluded from `gold_customer_analysis`.
- **Rule-Based Categorization:** `product_category` uses deterministic keyword regexes on `Description`; unmatched items fall into `Other Products` or `Unclassified`.
