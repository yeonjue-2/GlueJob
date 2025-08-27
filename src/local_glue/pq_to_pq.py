from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

def main():
    spark = SparkSession.builder \
        .appName("LocalParquetDedup") \
        .master("local[*]") \
        .getOrCreate()

    input_path = "./input_parquet"
    if not os.path.exists(input_path):
        os.makedirs(input_path)
        sample_data = [
            {"id": 1, "name": "Alice", "age": 25},
            {"id": 2, "name": "Bob", "age": 30},
            {"id": 3, "name": "Alice", "age": 25},  # 중복
        ]
        spark.createDataFrame(sample_data).write.mode("overwrite").parquet(input_path)

    df = spark.read.parquet(input_path)
    print("=== 원본 데이터 ===")
    df.show()

    dedup_cols = ["name", "age"]
    df_dedup = df.dropDuplicates(dedup_cols)
    print("=== 중복 제거 후 ===")
    df_dedup.show()

    output_path = "./output_parquet"
    df_dedup.coalesce(1).write.mode("overwrite").parquet(output_path)
    print(f"Deduplicated Parquet saved to {output_path}")

    spark.stop()

if __name__ == "__main__":
    main()
