from pyspark.sql import SparkSession
from pyspark.sql.functions import avg
import boto3
from botocore.client import Config
import io
import pandas as pd


def save_to_minio(df, bucket, path):
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='balashov',
        aws_secret_access_key='balashov123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )

    pandas_df = df.toPandas()
    parquet_buffer = io.BytesIO()
    pandas_df.to_parquet(parquet_buffer, engine='pyarrow', index=False)
    parquet_buffer.seek(0)

    s3_client.put_object(
        Bucket=bucket,
        Key=path,
        Body=parquet_buffer.getvalue(),
        ContentType='application/octet-stream'
    )


def read_csv_from_minio(spark, bucket, path):
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='balashov',
        aws_secret_access_key='balashov123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )

    response = s3_client.get_object(Bucket=bucket, Key=path)
    csv_data = response['Body'].read()
    pandas_df = pd.read_csv(io.BytesIO(csv_data))
    return spark.createDataFrame(pandas_df)


if __name__ == "__main__":
    spark = SparkSession.builder.appName("WhaleAnalytics").getOrCreate()

    df_groups = read_csv_from_minio(
        spark, "spark-results", "source_data/taxonomy_groups.csv"
    )
    df_whales = read_csv_from_minio(
        spark, "spark-results", "source_data/marine_animals.csv"
    )

    df_joined = (
        df_whales.join(
            df_groups,
            "species_group_id",
            "left"
        )
        .select(
            "whale_id",
            "common_name_ru",
            "common_name_en",
            "scientific_name",
            "group_name_ru",
            "group_name_en",
            "parent_id",
            "max_length_m",
            "weight_tons"
        )
    )

    df_stats = (
        df_joined.groupBy("group_name_ru")
        .agg(
            avg("max_length_m").alias("avg_length_m"),
            avg("weight_tons").alias("avg_weight_tons")
        )
        .orderBy("group_name_ru")
    )

    df_stats.show(truncate=False)

    save_to_minio(
        df_stats,
        "spark-results",
        "analytics/whales/group_stats.parquet"
    )

    spark.stop()