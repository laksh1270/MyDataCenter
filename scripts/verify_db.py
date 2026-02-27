import sqlite3
import pandas as pd

def verify_db():
    conn = sqlite3.connect("dwh_project.db")
    
    print("--- Verifying Table Row Counts ---")
    tables = [
        "bronze_crm_cust_info", "bronze_crm_prd_info", "bronze_crm_sales_details",
        "bronze_erp_cust_az12", "bronze_erp_loc_a101", "bronze_erp_px_cat_g1v2",
        "silver_crm_cust_info", "silver_crm_prd_info", "silver_crm_sales_details",
        "silver_erp_cust_az12", "silver_erp_loc_a101", "silver_erp_px_cat_g1v2",
    ]
    views = ["gold_dim_customers", "gold_dim_products", "gold_fact_sales"]
    
    for table in tables:
        try:
            count = pd.read_sql(f"SELECT COUNT(*) as count FROM {table}", conn).iloc[0, 0]
            print(f"{table}: {count} rows")
        except Exception as e:
            print(f"Error reading {table}: {e}")

    for view in views:
        try:
            count = pd.read_sql(f"SELECT COUNT(*) as count FROM {view}", conn).iloc[0, 0]
            print(f"{view}: {count} rows")
        except Exception as e:
            print(f"Error reading {view}: {e}")

    print("\n--- Sample Record From gold_dim_customers ---")
    print(pd.read_sql("SELECT * FROM gold_dim_customers LIMIT 1", conn).to_string(index=False))

    print("\n--- Sample Record From gold_fact_sales ---")
    print(pd.read_sql("SELECT * FROM gold_fact_sales LIMIT 1", conn).to_string(index=False))

    conn.close()

if __name__ == "__main__":
    verify_db()
