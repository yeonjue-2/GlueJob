from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    spark = SparkSession.builder \
        .appName("LocalGlueTest") \
        .master("local[*]") \
        .getOrCreate()

    data = [
        {"statsdate": "20250827", "device": "A", "impressionTime": 100},
        {"statsdate": "20250827", "device": "B", "impressionTime": 200},
        {"statsdate": "20250827", "device": "A", "impressionTime": 100},  # 중복
    ]
    df = spark.createDataFrame(data)

    print("=== 원본 데이터 ===")
    df.show()

    statsDate = "20250827"
    df_filtered = df.filter(F.col("statsdate") == statsDate)

    df_dedup = df_filtered.dropDuplicates(["device", "impressionTime"])
    print("=== 중복 제거 후 ===")
    df_dedup.show()

    df_dedup.write.mode("overwrite").parquet("./output_parquet")

    spark.stop()
    print("Batch end.")

if __name__ == "__main__":
    main()
