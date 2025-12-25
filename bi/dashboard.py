import streamlit as st
import pandas as pd
import boto3
from botocore.client import Config
import io


# ============================================================
# Page config
# ============================================================
st.set_page_config(
    page_title="HRM Training Analytics",
    layout="wide"
)

st.title("📊 Аналитика обучения и развития персонала")
st.markdown("Данные сформированы из слоя **dm** Big Data-системы (Spark + Airflow + MinIO).")


# ============================================================
# MinIO helper
# ============================================================
@st.cache_data
def load_parquet_from_minio(bucket, key):
    client = boto3.client(
        's3',
        endpoint_url='http://localhost:9000',
        aws_access_key_id='balashov',
        aws_secret_access_key='balashov123',
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )

    obj = client.get_object(Bucket=bucket, Key=key)
    data = obj['Body'].read()
    return pd.read_parquet(io.BytesIO(data))


# ============================================================
# Load DM data
# ============================================================
bucket = "spark-results"

df_effectiveness = load_parquet_from_minio(
    bucket,
    "dm/hrm/dm_training_effectiveness.parquet"
)

df_coverage = load_parquet_from_minio(
    bucket,
    "dm/hrm/dm_training_coverage.parquet"
)


# ============================================================
# Sidebar filters
# ============================================================
st.sidebar.header("Фильтры")

years = sorted(df_effectiveness["year"].unique())
selected_year = st.sidebar.selectbox("Год", years)

months = sorted(df_effectiveness["month"].unique())
selected_months = st.sidebar.multiselect(
    "Месяц",
    months,
    default=months
)

categories = sorted(df_effectiveness["category"].unique())
selected_categories = st.sidebar.multiselect(
    "Категория курса",
    categories,
    default=categories
)

departments = sorted(df_coverage["department"].unique())
selected_departments = st.sidebar.multiselect(
    "Подразделение",
    departments,
    default=departments
)


# ============================================================
# Apply filters
# ============================================================
df_eff_filt = df_effectiveness[
    (df_effectiveness["year"] == selected_year) &
    (df_effectiveness["month"].isin(selected_months)) &
    (df_effectiveness["category"].isin(selected_categories))
]

df_cov_filt = df_coverage[
    (df_coverage["year"] == selected_year) &
    (df_coverage["month"].isin(selected_months)) &
    (df_coverage["department"].isin(selected_departments))
]


# ============================================================
# Visualization 1: Completion rate by month
# ============================================================
st.subheader("📈 Завершённость обучения по месяцам")

chart_completion = (
    df_eff_filt
    .groupby("month", as_index=False)["completion_rate"]
    .mean()
    .sort_values("month")
)

st.line_chart(
    chart_completion.set_index("month")["completion_rate"]
)


# ============================================================
# Visualization 2: Courses effectiveness
# ============================================================
st.subheader("📊 Эффективность курсов")

courses_chart = (
    df_eff_filt
    .groupby("course_name", as_index=False)
    .agg(
        avg_completion_rate=("completion_rate", "mean"),
        avg_score=("avg_score", "mean"),
        total_cost=("total_cost", "sum")
    )
    .sort_values("avg_completion_rate", ascending=False)
)

st.bar_chart(
    courses_chart.set_index("course_name")[["avg_completion_rate", "avg_score"]]
)


# ============================================================
# Visualization 3: Coverage table by department
# ============================================================
st.subheader("📋 Покрытие обучением по подразделениям")

st.dataframe(
    df_cov_filt
    .sort_values("total_cost", ascending=False),
    use_container_width=True
)
