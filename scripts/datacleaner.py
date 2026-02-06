# import pandas as pd
# import re
# from sqlalchemy import create_engine
# from datetime import datetime

# def datacleaner():
#     # 1. Update paths to match Docker Volume mappings
#     # Inside Docker, your 'store_files' folder is at /opt/airflow/store_files/
#     input_file = '/opt/airflow/storefiles/raw_store_transactions.csv'
#     output_csv = '/opt/airflow/scripts/cleaned_file.csv'
    
#     print(f"Reading file from: {input_file}")
#     raw_transactions_df = pd.read_csv(input_file)

#     # 2. Cleaning logic (Fixed regex logic)
#     def clean_store_loc(x):
#         return re.sub(r"[^\w\s]", '', str(x))

#     def clean_mrp(x):
#         # Removes non-numeric characters except decimals
#         return float(re.sub(r"[^\d.]", '', str(x)))
    
#     def returndate(x):
#         return datetime.strptime(x , '%Y-%m-%d')

#     raw_transactions_df['STORE_LOCATION'] = raw_transactions_df['STORE_LOCATION'].map(clean_store_loc)
#     raw_transactions_df["MRP"] = raw_transactions_df["MRP"].map(clean_mrp)
#     raw_transactions_df['CP'] = raw_transactions_df['CP'].map(clean_mrp)
#     raw_transactions_df['SP'] = raw_transactions_df['SP'].map(clean_mrp)
#     raw_transactions_df['DISCOUNT'] = raw_transactions_df['DISCOUNT'].map(clean_mrp)
#     raw_transactions_df['Date'] = raw_transactions_df['Date'].map(returndate)
#     # 3. Export to CSV (Optional, for backup)
#     raw_transactions_df.to_csv(output_csv, index=False)

#     # 4. Load to MySQL
#     # Connection string format: mysql+mysqldb://<user>:<password>@<service_name>:<port>/<db_name>
#     # Note: 'mysql_db' is the service name from your docker-compose file.
#     engine = create_engine('mysql+mysqldb://root:root_password@mysql_db:3306/store_db')
    
#     try:
#         raw_transactions_df.to_sql('cleaned_store_sales', con=engine, if_exists='replace', index=False)
#         print("Successfully loaded data to MySQL table: cleaned_store_sales")
#     except Exception as e:
#         print(f"Error loading to MySQL: {e}")


from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, to_date

def datacleaner():
    # --- 1. SPARK SESSION START ---
    # Note: Humne MySQL connector JAR config mein add kiya hai taaki write kar sakein
    spark = SparkSession.builder \
        .appName("StoreDataCleaning") \
        .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.0.33") \
        .getOrCreate()

    # --- 2. READ DATA ---
    input_file = '/opt/airflow/data/raw/raw_store_transactions.csv'
    print(f"Reading file from: {input_file}")
    
    # inferSchema=True se Spark khud guess karega ki column string hai ya number
    raw_df = spark.read.csv(input_file, header=True, inferSchema=True)

    # --- 3. CLEANING LOGIC (Pandas vs Spark) ---
    print("Cleaning data...")

    cleaned_df = raw_df \
        .withColumn("STORE_LOCATION", regexp_replace(col("STORE_LOCATION"), r"[^\w\s]", "")) \
        .withColumn("MRP", regexp_replace(col("MRP"), r"[^\d.]", "").cast("double")) \
        .withColumn("CP", regexp_replace(col("CP"), r"[^\d.]", "").cast("double")) \
        .withColumn("SP", regexp_replace(col("SP"), r"[^\d.]", "").cast("double")) \
        .withColumn("DISCOUNT", regexp_replace(col("DISCOUNT"), r"[^\d.]", "").cast("double")) \
        .withColumn("Date", to_date(col("Date"), "yyyy-MM-dd"))

    # Debugging ke liye: Data print karke dekh le
    cleaned_df.show(5)

    # --- 4. EXPORT TO CSV (Optional Backup) ---
    # Spark folder banata hai file nahi, isliye folder path diya hai
    output_path = '/opt/airflow/data/processed'
    cleaned_df.write.mode("overwrite").option("header", "true").csv(output_path)

    # --- 5. LOAD TO MYSQL ---
    print("Writing to MySQL...")
    
    # Docker service name 'mysql_db' use kar rahe hain
    jdbc_url = "jdbc:mysql://mysql_db:3306/store_db"
    
    db_properties = {
        "user": "root",
        "password": "root_password",
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    try:
        cleaned_df.write.jdbc(
            url=jdbc_url,
            table="cleaned_store_sales",
            mode="overwrite",  # Pandas ka if_exists='replace'
            properties=db_properties
        )
        print("Successfully loaded data to MySQL table: cleaned_store_sales")
    except Exception as e:
        print(f"Error loading to MySQL: {e}")
    
    spark.stop()

if __name__ == "__main__":
    datacleaner()