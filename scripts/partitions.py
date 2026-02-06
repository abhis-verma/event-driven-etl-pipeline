from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month

def play_with_partitions():
    spark = SparkSession.builder \
        .appName("PartitioningPlayground") \
        .master("local[*]") \
        .getOrCreate()

    # --- 1. READ CLEANED DATA ---
    # Note: Spark folder path leta hai, wo khud andar ki saari part-files padh lega.
    input_path = "/opt/airflow/data/processed"
    print(f"Reading CLEANED data from: {input_path}")
    
    df = spark.read.csv(input_path, header=True, inferSchema=True)
    
    print("Data Schema:")
    df.printSchema() # Check kar types sahi hain na

    # --- 2. MULTI-LEVEL PARTITIONING ---
    # Sirf City nahi, hum City AND Month ke hisaab se data todenge.
    # Scenario: "Mujhe Bangalore ka December ka sales do." -> Spark seedha wahi folder kholega.
    
    # Pehle Date se Year aur Month nikal lete hain partitioning ke liye
    df_with_date = df.withColumn("Year", year(col("Date"))) \
                     .withColumn("Month", month(col("Date")))

    output_path = "/opt/airflow/data/processed/partitioned_by_city_date"
    
    print(f"Writing Partitioned Data to: {output_path}...")
    
    # PartitionBy mein hierarchy hoti hai: Pehle Location ka folder -> Uske andar Year -> Uske andar Month
    df_with_date.write.mode("overwrite") \
        .partitionBy("Store_Location", "Year", "Month") \
        .csv(output_path, header=True)
        
    print("Success! Folder structure check karo.")
    spark.stop()

if __name__ == "__main__":
    play_with_partitions()