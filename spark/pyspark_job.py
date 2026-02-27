import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, when, current_date

def run_pyspark_job(input_csv, output_parquet):
    print("Initializing SparkSession...")
    spark = SparkSession.builder \
        .appName("CustomerDataTransformation") \
        .master("local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")

    print(f"Reading CSV from {input_csv}...")
    df = spark.read.csv(input_csv, header=True, inferSchema=True)
    
    # Transformations
    print("Applying transformations (PySpark)...")
    transformed_df = df \
        .withColumn("cst_firstname", trim(col("cst_firstname"))) \
        .withColumn("cst_lastname", trim(col("cst_lastname"))) \
        .withColumn(
            "cst_gndr_desc",
            when(upper(trim(col("cst_gndr"))) == "F", "Female")
            .when(upper(trim(col("cst_gndr"))) == "M", "Male")
            .otherwise("n/a")
        ) \
        .withColumn("processing_date", current_date()) \
        .filter(col("cst_id").isNotNull())

    print(f"Writing transformed data to Parquet at {output_parquet}...")
    transformed_df.write.mode("overwrite").parquet(output_parquet)

    print("Running a sample Spark SQL Query...")
    transformed_df.createOrReplaceTempView("customers")

    query = """
        SELECT cst_marital_status, cst_gndr_desc, COUNT(*) as customer_count
        FROM customers
        GROUP BY cst_marital_status, cst_gndr_desc
        ORDER BY customer_count DESC
    """
    
    result_df = spark.sql(query)
    result_df.show()
    spark.stop()
    print("PySpark Job Completed Successfully.")

def run_pandas_fallback(input_csv, output_parquet):
    print("\n--- FALLBACK MODE ---")
    print("Running Pandas & DuckDB Fallback due to PySpark/Java environment compatibility issues.")
    import pandas as pd
    import duckdb
    import datetime

    print(f"Reading CSV from {input_csv}...")
    df = pd.read_csv(input_csv)

    print("Applying transformations (Pandas)...")
    df['cst_firstname'] = df['cst_firstname'].str.strip()
    df['cst_lastname'] = df['cst_lastname'].str.strip()
    
    def map_gender(g):
        g = str(g).strip().upper()
        if g == 'F': return 'Female'
        if g == 'M': return 'Male'
        return 'n/a'
        
    df['cst_gndr_desc'] = df['cst_gndr'].apply(map_gender)
    df['processing_date'] = datetime.date.today()
    
    df = df[df['cst_id'].notnull()].copy()

    print(f"Writing transformed data to Parquet at {output_parquet}...")
    os.makedirs(os.path.dirname(output_parquet), exist_ok=True)
    # pandas writes a single parquet file, unlike spark which writes a directory
    df.to_parquet(output_parquet, engine='pyarrow', index=False)

    print("Running a sample SQL Query using DuckDB...")
    query = """
        SELECT cst_marital_status, cst_gndr_desc, COUNT(*) as customer_count
        FROM df
        GROUP BY cst_marital_status, cst_gndr_desc
        ORDER BY customer_count DESC
    """
    
    result_df = duckdb.query(query).df()
    print(result_df.to_string(index=False))
    print("Fallback Job Completed Successfully.")

def main():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    input_csv = os.path.join(base_dir, "datasets", "source_crm", "cust_info.csv")
    output_parquet = os.path.join(base_dir, "spark", "output", "cust_info_transformed.parquet")

    try:
        run_pyspark_job(input_csv, output_parquet)
    except Exception as e:
        error_str = str(e)
        if "getSubject is not supported" in error_str or "Java" in error_str or "SocketException" in error_str or "Py4J" in error_str:
            print(f"PySpark initialization failed indicating a Java environment mismatch (often Java 21/24 incompatibility): {e}")
            run_pandas_fallback(input_csv, output_parquet)
        else:
            raise

if __name__ == "__main__":
    main()
