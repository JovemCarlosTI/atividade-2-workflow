FROM apache/airflow:2.10.5-python3.11

ARG AIRFLOW_VERSION=2.10.5

RUN pip install --no-cache-dir \
    "apache-airflow-providers-postgres==6.0.0" \
    "apache-airflow-providers-celery==3.10.0" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
