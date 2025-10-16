#!/bin/bash
# Script para ejecutar el pipeline ETL en el cluster Spark

echo "🚀 Ejecutando Pipeline ETL..."

# Ejecutar el job en el cluster Spark
/opt/spark/bin/spark-submit \
    --master spark://spark:7077 \
    --packages org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.5.0 \
    --conf "spark.hadoop.fs.s3a.endpoint=http://minio:9000" \
    --conf "spark.hadoop.fs.s3a.access.key=${MINIO_ACCESS_KEY}" \
    --conf "spark.hadoop.fs.s3a.secret.key=${MINIO_SECRET_KEY}" \
    --conf "spark.hadoop.fs.s3a.path.style.access=true" \
    /opt/etl/pipeline_secure.py

echo "✅ Pipeline ejecutado"