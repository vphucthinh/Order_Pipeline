FROM apache/airflow:slim-3.4.1-python3.13
USER root
RUN mkdir -p /opt/dbt /opt/pipeline /opt/airflow/state && chown -R airflow:0 /opt/dbt /opt/pipeline /opt/airflow/state
USER airflow
# BashOperator lives in the "standard" provider
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-standard \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.13.txt"
# dbt gets its own Python, so its packages cannot fight with Airflow's
RUN python -m venv /opt/dbt && /opt/dbt/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0 "psycopg[binary]==3.3.11"
ENV AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////opt/airflow/state/airflow.db
CMD ["standalone"]
