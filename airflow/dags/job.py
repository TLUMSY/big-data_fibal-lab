from pyspark.sql import SparkSession
import pyspark.sql.functions as f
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
    spark = SparkSession.builder \
        .appName("CinemaAnalytics") \
        .getOrCreate()

    df_directors = read_csv_from_minio(
        spark, "spark-results", "source_data/director.csv"
    )

    df_movies = read_csv_from_minio(
        spark, "spark-results", "source_data/movie.csv"
    )

    df_joined = (
        df_directors
        .join(df_movies, df_directors.id == df_movies.director_id, "inner")
        .select(
            df_movies.movie_title,
            df_directors.name,
            df_directors.experience_years
        )
    )

    df_filtered = df_joined.filter(
        f.col("experience_years") > 30
    )

    df_stats = (
        df_filtered
        .groupBy("name", "experience_years")
        .agg(f.count("*").alias("movies_count"))
        .orderBy("name")
    )

    df_result = df_stats.withColumn(
        "avg_experience_per_movie",
        f.col("experience_years") / f.col("movies_count")
    )

    df_result.show(truncate=False)

    save_to_minio(
        df_stats,
        "spark-results",
        "analytics/movies/group_stats.parquet"
    )

    spark.stop()
