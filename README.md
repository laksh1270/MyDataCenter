<div align="center">
  <h1>Data Warehouse ETL & Analytics Project 🚀</h1>
  <p>A comprehensive Data Engineering project demonstrating advanced ETL pipelines, Python-SQLite integration, Star Schema design, and Data Lake transformations using PySpark.</p>
</div>

---

## 📌 Project Objective
The goal of this project is to build an end-to-end Data Warehouse solution that ingests data from disparate source systems (CRM and ERP), performs robust extraction, transformation, and loading (ETL), and models the data into a **Star Schema** to fuel business intelligence and analytics.

This repository serves as a showcase of core **Data Engineering** concepts, illustrating how raw transactional data is refined into actionable, business-ready dimensions and facts.

## 📊 Dataset Used
The dataset represents two simulated internal systems of a retail company:
1. **CRM System (Customer Relationship Management)**: Contains customer details, product catalogs, and sales records.
2. **ERP System (Enterprise Resource Planning)**: Maintains customer demographics, regional data, and product category metadata.

*Data is provided in CSV format in the `datasets/` directory.*

## ⚙️ ETL Process
The ETL pipeline follows the medallion architecture (Bronze, Silver, Gold), orchestrating transformations systematically:

- **Bronze Layer**: Raw data ingestion. Data is loaded directly from external CSV files into `bronze_` tables in SQLite using Pandas. This layer stores historical and raw snapshots.
- **Silver Layer**: Data cleansing and standardization. The pipeline transforms the raw bronze data by handling missing values, standardizing dates and text formats, normalizing dimensions (e.g., mapping genders and marital statuses), and joining relational context. Data quality enforcement happens here.
- **Gold Layer**: Business-level data modeling. The silver data is restructured into a **Star Schema**, creating clean `dim_customers`, `dim_products`, and `fact_sales` views. This layer is optimized for analytical queries and BI dashboards.

## 🗄️ Schema Design (Star Schema)
The analytical model adopts a dimensional **Star Schema** design:
- **`fact_sales`**: Stores measurable quantitative data related to sales transactions (e.g., quantity, price, sales amount) and foreign keys to dimensions.
- **`dim_customers`**: A dimension table storing enriched customer attributes integrated from both CRM and ERP systems (name, country, gender, marital status).
- **`dim_products`**: A dimension table storing product hierarchies (category, subcategory) and metadata.

*This structure drastically improves analytical read performance and simplifies complex aggregations for BI engineers.*

## 💼 Business Use Case
By integrating the siloed CRM and ERP systems into a unified Data Warehouse, the enterprise can now:
1. **Analyze Sales Performance**: Understand revenue trends across different product categories and regions.
2. **Customer Segmentation**: Run demographic analytics based on marital status, gender, and age distributions.
3. **Operational Efficiency**: Eliminate manual data wrangling by using an automated, scheduled pipeline to refresh business metrics.

---

## 🐍 Python & SQLite Orchestration
The primary ETL pipeline is written in Python, enabling it to run entirely locally without requiring a heavy SQL Server installation.
- **`scripts/main.py`**: The orchestration script. It creates an in-memory or file-based `SQLite` database (`dwh_project.db`), handles file I/O using `pandas`, and executes complex SQL operations to build the Silver and Gold layers.

### How to Run Locally

1. Create a virtual environment and install the requirements:
   ```bash
   pip install pandas
   ```
2. Execute the Python ETL script:
   ```bash
   python scripts/main.py
   ```
   *(Wait a few seconds for data ingestion and transformation).*
3. Connect to `dwh_project.db` using any SQLite client (e.g., DBeaver, DB Browser for SQLite) to query the `gold_` views!

---

## ⚡ PySpark Extension (Data Lake Transformation)
To demonstrate large-scale data processing patterns typically seen in Azure Databricks or AWS EMR, a PySpark extension was added. 

**Path:** `spark/pyspark_job.py`
- It simulates a Data Lake transformation step by reading a raw `CSV`, performing parallelized data wrangling (trimming strings, replacing nulls, mapping enum values, adding audit columns).
- Outputs the clean data as columnar **Parquet** files into `spark/output/` for highly efficient downstream reading.
- Concludes by demonstrating Spark SQL's capability to aggregate demographic data instantly.

*Note: The script includes a seamless fallback to `pandas` and `duckdb` if your local environment lacks Java 11/17 (e.g., running Java 24) to ensure the project remains runnable anywhere!*

### Running PySpark
```bash
pip install pyspark duckdb pyarrow
python spark/pyspark_job.py
```

---

## 💡 Why This Project Fits a Data Engineering Resume
- **SQL Mastery**: Writing robust `CREATE TABLE AS SELECT` statements, Window Functions (`ROW_NUMBER`, `LEAD`), `COALESCE`, and `CASE` statements.
- **ETL Fundamentals**: Showcases a clear understanding of the Medallion Architecture (Bronze -> Silver -> Gold).
- **Data Modeling**: Demonstrates practical Star Schema construction.
- **Big Data Processing**: Usage of PySpark and Parquet reflects modern Cloud Data Lake paradigms (like Azure Databricks and Delta Lake).
- **Python Automation**: The entire process is wrapped in a clean, reproducible, and automated Python script.
