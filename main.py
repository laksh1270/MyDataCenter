import sqlite3
import pandas as pd
import os
import time

def load_bronze(conn):
    print("================================================")
    print("Loading Bronze Layer")
    print("================================================")
    
    datasets = {
        'bronze_crm_cust_info': 'datasets/source_crm/cust_info.csv',
        'bronze_crm_prd_info': 'datasets/source_crm/prd_info.csv',
        'bronze_crm_sales_details': 'datasets/source_crm/sales_details.csv',
        'bronze_erp_loc_a101': 'datasets/source_erp/loc_a101.csv',
        'bronze_erp_cust_az12': 'datasets/source_erp/cust_az12.csv',
        'bronze_erp_px_cat_g1v2': 'datasets/source_erp/px_cat_g1v2.csv'
    }

    for table_name, file_path in datasets.items():
        start_time = time.time()
        print(f">> Loading {table_name} from {file_path}")
        df = pd.read_csv(file_path)
        # Using if_exists='replace' to truncate/replace tables if they exist
        df.to_sql(table_name, conn, if_exists='replace', index=False)
        print(f">> Load Duration: {time.time() - start_time:.2f} seconds")
        print(">> -------------")

def load_silver(conn):
    print("================================================")
    print("Loading Silver Layer")
    print("================================================")

    cursor = conn.cursor()

    silver_queries = {
        "silver_crm_cust_info": """
            DROP TABLE IF EXISTS silver_crm_cust_info;
            CREATE TABLE silver_crm_cust_info AS
            SELECT
                cst_id,
                cst_key,
                TRIM(cst_firstname) AS cst_firstname,
                TRIM(cst_lastname) AS cst_lastname,
                CASE 
                    WHEN UPPER(TRIM(cst_marital_status)) = 'S' THEN 'Single'
                    WHEN UPPER(TRIM(cst_marital_status)) = 'M' THEN 'Married'
                    ELSE 'n/a'
                END AS cst_marital_status,
                CASE 
                    WHEN UPPER(TRIM(cst_gndr)) = 'F' THEN 'Female'
                    WHEN UPPER(TRIM(cst_gndr)) = 'M' THEN 'Male'
                    ELSE 'n/a'
                END AS cst_gndr,
                cst_create_date,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY cst_id ORDER BY cst_create_date DESC) AS flag_last
                FROM bronze_crm_cust_info
                WHERE cst_id IS NOT NULL
            ) t
            WHERE flag_last = 1;
        """,
        "silver_crm_prd_info": """
            DROP TABLE IF EXISTS silver_crm_prd_info;
            CREATE TABLE silver_crm_prd_info AS
            SELECT
                prd_id,
                REPLACE(SUBSTR(prd_key, 1, 5), '-', '_') AS cat_id,
                SUBSTR(prd_key, 7) AS prd_key,
                prd_nm,
                IFNULL(prd_cost, 0) AS prd_cost,
                CASE 
                    WHEN UPPER(TRIM(prd_line)) = 'M' THEN 'Mountain'
                    WHEN UPPER(TRIM(prd_line)) = 'R' THEN 'Road'
                    WHEN UPPER(TRIM(prd_line)) = 'S' THEN 'Other Sales'
                    WHEN UPPER(TRIM(prd_line)) = 'T' THEN 'Touring'
                    ELSE 'n/a'
                END AS prd_line,
                CAST(prd_start_dt AS DATE) AS prd_start_dt,
                date(
                    LEAD(prd_start_dt) OVER (PARTITION BY prd_key ORDER BY prd_start_dt), 
                    '-1 day'
                ) AS prd_end_dt,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM bronze_crm_prd_info;
        """,
        "silver_crm_sales_details": """
            DROP TABLE IF EXISTS silver_crm_sales_details;
            CREATE TABLE silver_crm_sales_details AS
            SELECT 
                sls_ord_num,
                sls_prd_key,
                sls_cust_id,
                CASE 
                    WHEN sls_order_dt = 0 OR LENGTH(CAST(sls_order_dt AS VARCHAR)) != 8 THEN NULL
                    ELSE substr(CAST(sls_order_dt AS VARCHAR), 1, 4) || '-' || substr(CAST(sls_order_dt AS VARCHAR), 5, 2) || '-' || substr(CAST(sls_order_dt AS VARCHAR), 7, 2)
                END AS sls_order_dt,
                CASE 
                    WHEN sls_ship_dt = 0 OR LENGTH(CAST(sls_ship_dt AS VARCHAR)) != 8 THEN NULL
                    ELSE substr(CAST(sls_ship_dt AS VARCHAR), 1, 4) || '-' || substr(CAST(sls_ship_dt AS VARCHAR), 5, 2) || '-' || substr(CAST(sls_ship_dt AS VARCHAR), 7, 2)
                END AS sls_ship_dt,
                CASE 
                    WHEN sls_due_dt = 0 OR LENGTH(CAST(sls_due_dt AS VARCHAR)) != 8 THEN NULL
                    ELSE substr(CAST(sls_due_dt AS VARCHAR), 1, 4) || '-' || substr(CAST(sls_due_dt AS VARCHAR), 5, 2) || '-' || substr(CAST(sls_due_dt AS VARCHAR), 7, 2)
                END AS sls_due_dt,
                CASE 
                    WHEN sls_sales IS NULL OR sls_sales <= 0 OR sls_sales != sls_quantity * ABS(sls_price) 
                        THEN sls_quantity * ABS(sls_price)
                    ELSE sls_sales
                END AS sls_sales,
                sls_quantity,
                CASE 
                    WHEN sls_price IS NULL OR sls_price <= 0 
                        THEN sls_sales / NULLIF(sls_quantity, 0)
                    ELSE sls_price
                END AS sls_price,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM bronze_crm_sales_details;
        """,
        "silver_erp_cust_az12": """
            DROP TABLE IF EXISTS silver_erp_cust_az12;
            CREATE TABLE silver_erp_cust_az12 AS
            SELECT
                CASE
                    WHEN cid LIKE 'NAS%' THEN SUBSTR(cid, 4)
                    ELSE cid
                END AS cid, 
                CASE
                    WHEN bdate > CURRENT_TIMESTAMP THEN NULL
                    ELSE bdate
                END AS bdate,
                CASE
                    WHEN UPPER(TRIM(gen)) IN ('F', 'FEMALE') THEN 'Female'
                    WHEN UPPER(TRIM(gen)) IN ('M', 'MALE') THEN 'Male'
                    ELSE 'n/a'
                END AS gen,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM bronze_erp_cust_az12;
        """,
        "silver_erp_loc_a101": """
            DROP TABLE IF EXISTS silver_erp_loc_a101;
            CREATE TABLE silver_erp_loc_a101 AS
            SELECT
                REPLACE(cid, '-', '') AS cid, 
                CASE
                    WHEN TRIM(cntry) = 'DE' THEN 'Germany'
                    WHEN TRIM(cntry) IN ('US', 'USA') THEN 'United States'
                    WHEN TRIM(cntry) = '' OR cntry IS NULL THEN 'n/a'
                    ELSE TRIM(cntry)
                END AS cntry,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM bronze_erp_loc_a101;
        """,
        "silver_erp_px_cat_g1v2": """
            DROP TABLE IF EXISTS silver_erp_px_cat_g1v2;
            CREATE TABLE silver_erp_px_cat_g1v2 AS
            SELECT
                id,
                cat,
                subcat,
                maintenance,
                CURRENT_TIMESTAMP AS dwh_create_date
            FROM bronze_erp_px_cat_g1v2;
        """
    }

    for table_name, query in silver_queries.items():
        start_time = time.time()
        print(f">> Running transformation for {table_name}")
        cursor.executescript(query)
        print(f">> Duration: {time.time() - start_time:.2f} seconds")
        print(">> -------------")

def load_gold(conn):
    print("================================================")
    print("Loading Gold Layer (Views)")
    print("================================================")
    
    cursor = conn.cursor()

    gold_queries = {
        "gold_dim_customers": """
            DROP VIEW IF EXISTS gold_dim_customers;
            CREATE VIEW gold_dim_customers AS
            SELECT
                ROW_NUMBER() OVER (ORDER BY cst_id) AS customer_key,
                ci.cst_id                          AS customer_id,
                ci.cst_key                         AS customer_number,
                ci.cst_firstname                   AS first_name,
                ci.cst_lastname                    AS last_name,
                la.cntry                           AS country,
                ci.cst_marital_status              AS marital_status,
                CASE 
                    WHEN ci.cst_gndr != 'n/a' THEN ci.cst_gndr 
                    ELSE COALESCE(ca.gen, 'n/a')  			   
                END                                AS gender,
                ca.bdate                           AS birthdate,
                ci.cst_create_date                 AS create_date
            FROM silver_crm_cust_info ci
            LEFT JOIN silver_erp_cust_az12 ca
                ON ci.cst_key = ca.cid
            LEFT JOIN silver_erp_loc_a101 la
                ON ci.cst_key = la.cid;
        """,
        "gold_dim_products": """
            DROP VIEW IF EXISTS gold_dim_products;
            CREATE VIEW gold_dim_products AS
            SELECT
                ROW_NUMBER() OVER (ORDER BY pn.prd_start_dt, pn.prd_key) AS product_key,
                pn.prd_id       AS product_id,
                pn.prd_key      AS product_number,
                pn.prd_nm       AS product_name,
                pn.cat_id       AS category_id,
                pc.cat          AS category,
                pc.subcat       AS subcategory,
                pc.maintenance  AS maintenance,
                pn.prd_cost     AS cost,
                pn.prd_line     AS product_line,
                pn.prd_start_dt AS start_date
            FROM silver_crm_prd_info pn
            LEFT JOIN silver_erp_px_cat_g1v2 pc
                ON pn.cat_id = pc.id
            WHERE pn.prd_end_dt IS NULL;
        """,
        "gold_fact_sales": """
            DROP VIEW IF EXISTS gold_fact_sales;
            CREATE VIEW gold_fact_sales AS
            SELECT
                sd.sls_ord_num  AS order_number,
                pr.product_key  AS product_key,
                cu.customer_key AS customer_key,
                sd.sls_order_dt AS order_date,
                sd.sls_ship_dt  AS shipping_date,
                sd.sls_due_dt   AS due_date,
                sd.sls_sales    AS sales_amount,
                sd.sls_quantity AS quantity,
                sd.sls_price    AS price
            FROM silver_crm_sales_details sd
            LEFT JOIN gold_dim_products pr
                ON sd.sls_prd_key = pr.product_number
            LEFT JOIN gold_dim_customers cu
                ON sd.sls_cust_id = cu.customer_id;
        """
    }

    for view_name, query in gold_queries.items():
        start_time = time.time()
        print(f">> Creating view {view_name}")
        cursor.executescript(query)
        print(f">> Duration: {time.time() - start_time:.2f} seconds")
        print(">> -------------")

def main():
    db_path = "dwh_project.db"
    print(f"Connecting to SQLite Database at {os.path.abspath(db_path)}")
    conn = sqlite3.connect(db_path)

    try:
        batch_start_time = time.time()
        
        load_bronze(conn)
        load_silver(conn)
        load_gold(conn)

        print("==========================================")
        print("ETL Pipeline Completed Successfully!")
        print(f"Total Duration: {time.time() - batch_start_time:.2f} seconds")
        print("==========================================")
    except Exception as e:
        print("==========================================")
        print("ERROR OCCURRED DURING ETL")
        print(f"Error Message: {e}")
        print("==========================================")
    finally:
        conn.close()

if __name__ == "__main__":
    main()
