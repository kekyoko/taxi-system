FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl && rm -rf /var/lib/apt/lists/*
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/project SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
RUN pip install --no-cache-dir pyspark==3.5.3 fastapi==0.115.6 uvicorn==0.34.0 psycopg[binary]==3.2.3 requests==2.32.3
WORKDIR /project
COPY dpc /project/dpc
