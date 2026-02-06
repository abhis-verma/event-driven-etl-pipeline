
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, to_date

def datacleaner():

    spark = SparkSession.builder \
        .appName("StoreDataCleaning") \
        .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.0.33") \
        .getOrCreate()

    db_user = os.getenv("DB_USER", "root")      
    db_password = os.getenv("MYSQL_ROOT_PASSWORD")


    #read data
    input_file = '/opt/airflow/data/raw/raw_store_transactions.csv'
    print(f"Reading file from: {input_file}")
    
    raw_df = spark.read.csv(input_file, header=True, inferSchema=True)

    print("Cleaning data...")

    cleaned_df = raw_df \
        .withColumn("STORE_LOCATION", regexp_replace(col("STORE_LOCATION"), r"[^\w\s]", "")) \
        .withColumn("MRP", regexp_replace(col("MRP"), r"[^\d.]", "").cast("double")) \
        .withColumn("CP", regexp_replace(col("CP"), r"[^\d.]", "").cast("double")) \
        .withColumn("SP", regexp_replace(col("SP"), r"[^\d.]", "").cast("double")) \
        .withColumn("DISCOUNT", regexp_replace(col("DISCOUNT"), r"[^\d.]", "").cast("double")) \
        .withColumn("Date", to_date(col("Date"), "yyyy-MM-dd"))


    cleaned_df.show(5)


    output_path = '/opt/airflow/data/processed'
    cleaned_df.write.mode("overwrite").option("header", "true").csv(output_path)


    print("Writing to MySQL...")
    

    jdbc_url = "jdbc:mysql://mysql_db:3306/store_db"
    
    db_properties = {
        "user": db_user,
        "password": db_password,
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    try:
        cleaned_df.write.jdbc(
            url=jdbc_url,
            table="cleaned_store_sales",
            mode="overwrite",  
            properties=db_properties
        )
        print("Successfully loaded data to MySQL table: cleaned_store_sales")
    except Exception as e:
        print(f"Error loading to MySQL: {e}")
    
    spark.stop()

if __name__ == "__main__":
    datacleaner()