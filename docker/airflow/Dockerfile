FROM apache/airflow:2.9.1-python3.11

USER airflow
RUN pip install --no-cache-dir \
    redis==5.0.4 \
    psycopg2-binary==2.9.9 \
    google-genai==1.5.0
