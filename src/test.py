from pyspark.sql import SparkSession
from pyspark.sql import Row

def main():
    spark = SparkSession.builder \
        .appName("LocalPySparkTest") \
        .master("local[*]") \
        .getOrCreate()

    data = [
        Row(id=1, name="Alice", age=25),
        Row(id=2, name="Bob", age=30),
        Row(id=3, name="Alice", age=25),  # 중복
        Row(id=4, name="Charlie", age=35)
    ]

    df = spark.createDataFrame(data)
    print("=== 원본 데이터 ===")
    df.show()

    df_dedup = df.dropDuplicates(["name", "age"])
    print("=== 중복 제거 후 데이터 ===")
    df_dedup.show()

    spark.stop()
    print("Batch end.")

if __name__ == "__main__":
    main()
