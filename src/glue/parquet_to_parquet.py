import sys
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

def main():
    # 1. Glue 초기화
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session

    # 2. Job 파라미터
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "input_s3_path", "output_s3_path"])
    input_path = args["input_s3_path"]
    output_path = args["output_s3_path"]
    Job.init(args["JOB_NAME"], glueContext)

    # 3. Parquet 읽기
    df = spark.read.parquet(input_path)
    print("=== 원본 데이터 ===")
    df.show()

    # 4. 중복 제거 (원하는 컬럼 기준)
    dedup_cols = ["name", "age"]  # 필요시 변경
    df_dedup = df.dropDuplicates(dedup_cols)
    print("=== 중복 제거 후 ===")
    df_dedup.show()

    # 5. S3에 저장
    df_dedup.coalesce(1).write.mode("overwrite").parquet(output_path)
    print(f"Deduplicated Parquet saved to {output_path}")

    Job.commit()
    spark.stop()

if __name__ == "__main__":
    main()
