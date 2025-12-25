from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    avg,
    sum as _sum,
    to_date,
    month,
    year,
    when
)
import boto3
from botocore.client import Config
import io
import pandas as pd


# ============================================================
# MinIO helpers
# ============================================================
def s3_client():
    return boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='balashov',
        aws_secret_access_key='balashov123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )


def read_csv_from_minio(spark, bucket, path):
    client = s3_client()
    obj = client.get_object(Bucket=bucket, Key=path)
    data = obj['Body'].read()
    pdf = pd.read_csv(io.BytesIO(data))
    return spark.createDataFrame(pdf)


def save_parquet_to_minio(df, bucket, path):
    client = s3_client()

    pdf = df.toPandas()
    buffer = io.BytesIO()
    pdf.to_parquet(buffer, engine='pyarrow', index=False)
    buffer.seek(0)

    client.put_object(
        Bucket=bucket,
        Key=path,
        Body=buffer.getvalue(),
        ContentType='application/octet-stream'
    )


# ============================================================
# Main ETL
# ============================================================
if __name__ == "__main__":
    spark = SparkSession.builder.appName("HRM_Training_Analytics").getOrCreate()

    print("============================================================")
    print("=== HRM TRAINING ANALYTICS ETL STARTED ======================")
    print("============================================================")

    bucket = "spark-results"

    # ------------------------------------------------------------
    # RAW layer
    # ------------------------------------------------------------
    df_employees_raw = read_csv_from_minio(
        spark, bucket, "source_data/employees.csv"
    )
    df_courses_raw = read_csv_from_minio(
        spark, bucket, "source_data/courses.csv"
    )
    df_events_raw = read_csv_from_minio(
        spark, bucket, "source_data/training_events.csv"
    )

    print(f"[INFO] Employees RAW count: {df_employees_raw.count()}")
    print(f"[INFO] Courses RAW count: {df_courses_raw.count()}")
    print(f"[INFO] Training events RAW count: {df_events_raw.count()}")

    # ------------------------------------------------------------
    # STAGING layer
    # ------------------------------------------------------------
    df_employees = (
        df_employees_raw
        .withColumn("hire_date", to_date(col("hire_date")))
    )

    df_courses = df_courses_raw

    df_events = (
        df_events_raw
        .withColumn("request_date", to_date(col("request_date")))
        .withColumn("start_date", to_date(col("start_date")))
        .withColumn("end_date", to_date(col("end_date")))
        .withColumn(
            "is_completed",
            when(col("status") == "COMPLETED", 1).otherwise(0)
        )
        .withColumn("year", year(col("start_date")))
        .withColumn("month", month(col("start_date")))
    )

    # ------------------------------------------------------------
    # FACT (events + dimensions)
    # ------------------------------------------------------------
    df_fact = (
        df_events
        .join(df_employees, "employee_id", "left")
        .join(df_courses, "course_id", "left")
    )

    print(f"[INFO] Fact table rows after join: {df_fact.count()}")
    print("[INFO] Fact table schema:")
    df_fact.printSchema()

    # ------------------------------------------------------------
    # DM 1: Training effectiveness
    # ------------------------------------------------------------
    dm_training_effectiveness = (
        df_fact
        .groupBy("year", "month", "course_id", "course_name", "category")
        .agg(
            count("*").alias("enrolled_cnt"),
            _sum("is_completed").alias("completed_cnt"),
            avg("score").alias("avg_score"),
            _sum("cost_rub").alias("total_cost")
        )
        .withColumn(
            "completion_rate",
            col("completed_cnt") / col("enrolled_cnt")
        )
        .orderBy("year", "month", "course_name")
    )

    print(
        f"[INFO] DM Training Effectiveness rows: "
        f"{dm_training_effectiveness.count()}"
    )
    print("[INFO] DM Training Effectiveness schema:")
    dm_training_effectiveness.printSchema()

    print("[INFO] Sample rows from DM Training Effectiveness (limit 10):")
    dm_training_effectiveness.show(10, truncate=False)

    # ------------------------------------------------------------
    # DM 2: Training coverage by department
    # ------------------------------------------------------------
    dm_training_coverage = (
        df_fact
        .groupBy("year", "month", "department")
        .agg(
            count("employee_id").alias("trained_cnt"),
            _sum("cost_rub").alias("total_cost")
        )
        .orderBy("year", "month", "department")
    )

    print(
        f"[INFO] DM Training Coverage rows: "
        f"{dm_training_coverage.count()}"
    )
    print("[INFO] DM Training Coverage schema:")
    dm_training_coverage.printSchema()

    print("[INFO] Sample rows from DM Training Coverage (limit 10):")
    dm_training_coverage.show(10, truncate=False)

    # ------------------------------------------------------------
    # SAVE DM layer
    # ------------------------------------------------------------
    save_parquet_to_minio(
        dm_training_effectiveness,
        bucket,
        "dm/hrm/dm_training_effectiveness.parquet"
    )

    save_parquet_to_minio(
        dm_training_coverage,
        bucket,
        "dm/hrm/dm_training_coverage.parquet"
    )

    print("============================================================")
    print("=== HRM TRAINING ANALYTICS ETL FINISHED SUCCESSFULLY ========")
    print("============================================================")

    spark.stop()
