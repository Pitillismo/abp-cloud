import os
import sys
from pyspark.sql import SparkSession, functions as F

# Configuración desde variables de entorno (inyectadas por Docker Compose)
MINIO_ENDPOINT = "http://minio:9000"
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minio")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minio123")
BRONZE_BUCKET = "s3a://abp-datalake/bronze"
SILVER_BUCKET = "s3a://abp-datalake/silver"

POSTGRES_URL = "jdbc:postgresql://postgres:5432/dwh"
POSTGRES_USER = os.getenv("POSTGRES_USER", "abp")
POSTGRES_PWD = os.getenv("POSTGRES_PASSWORD", "abp123")


def create_spark_session():
    """Crear sesión de Spark configurada para MinIO y PostgreSQL"""
    return (
        SparkSession.builder.appName("ABP-ETL-Pipeline")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.jars", "/opt/extra-jars/postgresql-42.5.0.jar,/opt/extra-jars/hadoop-aws-3.3.4.jar")
        .getOrCreate()
    )


def validate_environment():
    """Validar que las variables críticas estén presentes"""
    required_vars = {
        "MINIO_ACCESS_KEY": ACCESS_KEY,
        "MINIO_SECRET_KEY": SECRET_KEY,
        "POSTGRES_USER": POSTGRES_USER,
        "POSTGRES_PASSWORD": POSTGRES_PWD
    }

    missing = [k for k, v in required_vars.items() if not v]
    if missing:
        print(f"❌ Error: Variables de entorno faltantes: {missing}")
        print("💡 Asegúrate de que el Docker Compose tenga las variables configuradas")
        return False
    return True


def process_bronze_to_silver(spark):
    """Procesar datos de Bronze a Silver"""
    print("📥 Leyendo datos desde Bronze...")

    # Leer todos los archivos CSV de bronze
    df = spark.read.option("header", "true").csv(f"{BRONZE_BUCKET}/*.csv")

    print(f"✅ Datos leídos: {df.count()} registros")
    df.show(5, truncate=False)

    # Transformaciones
    df_clean = (
        df
        .withColumn("amount", F.regexp_replace(F.col("amount"), "[$,]", "").cast("double"))
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("ingestion_ts", F.current_timestamp())
        .filter(
            F.col("user_id").isNotNull() &
            F.col("amount").isNotNull() &
            F.col("country").isNotNull() &
            F.col("event_ts").isNotNull()
        )
        .withColumn("year", F.year("event_ts"))
        .withColumn("month", F.month("event_ts"))
        .withColumn("day", F.dayofmonth("event_ts"))
    )

    print("🔄 Escribiendo datos a Silver...")

    # Escribir a Silver en MinIO (Parquet particionado)
    (
        df_clean
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("year", "month")
        .parquet(f"{SILVER_BUCKET}/transactions/")
    )

    print("✅ Datos escritos a Silver exitosamente")
    return df_clean


def load_to_postgres(spark, df):
    """Cargar datos a PostgreSQL"""
    print("🗄️ Cargando datos a PostgreSQL...")

    try:
        (
            df
            .select("user_id", "amount", "country", "event_ts", "ingestion_ts")
            .write
            .mode("append")
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", "silver.fact_transactions")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PWD)
            .option("driver", "org.postgresql.Driver")
            .save()
        )
        print("✅ Datos cargados a PostgreSQL exitosamente")
    except Exception as e:
        print(f"❌ Error cargando a PostgreSQL: {e}")
        raise


def main():
    """Función principal del pipeline ETL"""
    print("🚀 Iniciando Pipeline ETL...")

    if not validate_environment():
        sys.exit(1)

    spark = None
    try:
        spark = create_spark_session()

        # Paso 1: Bronze → Silver
        df_clean = process_bronze_to_silver(spark)

        # Paso 2: Silver → PostgreSQL
        load_to_postgres(spark, df_clean)

        print("🎉 Pipeline ETL completado exitosamente!")

    except Exception as e:
        print(f"💥 Error en el pipeline: {e}")
        raise
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()