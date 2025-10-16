# ☁️ Proyecto ABP Cloud Computing

**Bootcamp Ingeniería de Datos – Módulo 9: Cloud Computing**

Este proyecto implementa un flujo completo de procesamiento de datos en la nube utilizando **contenedores Docker** con servicios interconectados que simulan una arquitectura moderna tipo AWS (S3, Glue, RDS, QuickSight) mediante herramientas open source.

---

## 🚀 Arquitectura General

┌──────────────┐ ┌──────────────┐ ┌───────────────┐ ┌──────────────┐
│ MinIO │───▶───▶│ Spark │───▶───▶│ PostgreSQL │───▶───▶│ Metabase │
│ (Data Lake) │ │ (ETL Engine) │ │ (Data Warehouse)│ │ (BI Layer) │
└──────────────┘ └──────────────┘ └───────────────┘ └──────────────┘

## 📋 Descripción

Este proyecto simula una arquitectura cloud AWS usando tecnologías open-source:
- **MinIO** como Amazon S3 (almacenamiento objeto)
- **Apache Spark 3.4** como AWS Glue/EMR (procesamiento ETL)
- **PostgreSQL** como Amazon Redshift (data warehouse)
- **Metabase** como Amazon QuickSight (BI y visualización)

---

### Stack Tecnológico

| Capa | AWS Service | Equivalencia Local |
|------|-------------|-------------------|
| **Almacenamiento** | Amazon S3 | MinIO |
| **Procesamiento** | AWS Glue/EMR | Apache Spark 3.4.1 |
| **Data Warehouse** | Amazon Redshift | PostgreSQL 15 |
| **BI/Visualización** | Amazon QuickSight | Metabase |
| **Orquestación** | - | Docker Compose |

### Flujo de Datos
CSV Files → MinIO (Bronze) → Spark ETL → MinIO (Silver) → PostgreSQL → Metabase

---

## 🧱 Estructura del proyecto
```bash
proyecto-abp/
├── data/
│   └── bronze/
│       └── ejemplo.csv          # Datos de ejemplo 
├── docker/
│   └── spark/
│       └── Dockerfile           # Imagen Spark 
├── etl/
│   └── glue_job_etl_local.py    # Pipeline ETL principal (PySpark)
├── jars/                        # Drivers necesarios
│   ├── hadoop-aws-3.3.4.jar
│   ├── aws-java-sdk-bundle-1.12.262.jar
│   └── postgresql-42.7.3.jar
├── sql/
│   └── postgres_init.sql        # Schema inicial: fact_transactions
├── docker-compose.yml           # Orquestación completa
└── README.md
```
---

## ⚙️ Configuración e instalación

### 1️⃣ Prerrequisitos

- **Docker Desktop** (Windows / Linux / macOS)
- **PyCharm** o editor de código con terminal integrada
- **Puertos libres:** `3000, 5433, 7077, 8080, 8081, 9000, 9001`
- **8GB RAM** mínimo recomendado
- **10GB** espacio libre en disco

### 2️⃣ Clonar el repositorio

```bash
git clone https://github.com/<tu-usuario>/abp-cloud.git
cd abp-cloud
```

### 3️⃣ Descargar los JARs necesarios (una sola vez)
```bash
mkdir jars
curl -L -o jars/hadoop-aws-3.3.4.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
curl -L -o jars/aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
curl -L -o jars/postgresql-42.7.3.jar https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar
```
### 4️⃣ Levantar la infraestructura
```bash
docker compose up -d
```
### 5️⃣ Verificar servicios
```bash
# Verificar estado de todos los servicios
docker compose ps

# Ver logs en tiempo real
docker compose logs -f

# Verificar servicios específicos
docker compose logs spark
docker compose logs minio
docker compose logs postgres
```
### 🔁 Ejecución del proceso ETL
#### 1️⃣ Validar conexión y buckets

Accede a MinIO Console: http://localhost:9001

Usuario: minio

Contraseña: minio123

Verifica que exista el bucket abp-datalake con:

✅ abp-datalake/bronze/ejemplo.csv

✅ abp-datalake/silver/ (vacío inicialmente)

✅ abp-datalake/gold/ (vacío inicialmente)

Si no aparece el archivo de ejemplo:
```bash
docker compose up -d --force-recreate mc
```

#### 2️⃣ Ejecutar ETL en el clúster Spark
```bash
docker compose exec spark /bin/bash -lc '
/opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --conf spark.driver.extraClassPath=/opt/extra-jars/hadoop-aws-3.3.4.jar:/opt/extra-jars/aws-java-sdk-bundle-1.12.262.jar:/opt/extra-jars/postgresql-42.7.3.jar \
  --conf spark.executor.extraClassPath=/opt/extra-jars/hadoop-aws-3.3.4.jar:/opt/extra-jars/aws-java-sdk-bundle-1.12.262.jar:/opt/extra-jars/postgresql-42.7.3.jar \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.access.key=minio \
  --conf spark.hadoop.fs.s3a.secret.key=minio123 \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  /opt/etl/glue_job_etl_local.py
'
```

#### 3️⃣ Resultados esperados
En MinIO (Silver Layer):

✅ abp-datalake/silver/transactions/ → contiene archivos .parquet particionados y _SUCCESS

En PostgreSQL:
```bash
SELECT * FROM fact_transactions;

 tx_id | user_id | amount | country | event_ts             | ingestion_ts
-------+----------+--------+---------+---------------------+----------------------------
 1     | u1       | 10.00  | CL      | 2025-10-10 10:00:00 | 2025-10-16 02:50:34
 2     | u2       | 25.00  | PE      | 2025-10-10 11:00:00 | 2025-10-16 02:50:34
 3     | u3       | 15.00  | CL      | 2025-10-10 12:00:00 | 2025-10-16 02:50:34
```

### 📊 Visualización en Metabase

#### 1️⃣ Configuración inicial
Abre http://localhost:3000 y completa:

Información de administrador:

Nombre: Admin

Email: admin@abp.com

Contraseña: abp123456

Conectar base de datos:

Tipo: PostgreSQL

Nombre: FinTech DWH

Host: postgres

Port: 5432

Database name: dwh

Username: abp

Password: abp123

#### 2️⃣ Crear primer dashboard
Nueva pregunta → Consulta simple

Seleccionar tabla: silver.fact_transactions

Visualización: Gráfico de barras

Configurar:

Eje X: country

Eje Y: Sum of amount

Ejemplo de consulta SQL:
```bash
SELECT 
  country,
  SUM(amount) as total_amount,
  COUNT(*) as transaction_count
FROM silver.fact_transactions 
GROUP BY country
ORDER BY total_amount DESC;
```
### 🛠️ Comandos útiles de mantenimiento
```bash
# Detener todos los servicios
docker compose down

# Reiniciar servicios específicos
docker compose restart spark spark-worker

# Ver uso de recursos
docker stats

# Limpiar volúmenes (ADVERTENCIA: elimina todos los datos)
docker compose down -v

# Reconstruir imágenes
docker compose build --no-cache

# Ver espacio en disco
docker system df
```
### 🔍 Monitoreo de servicios

Servicio	URL	Propósito
Spark Master UI	http://localhost:8080	Monitoreo de jobs Spark
MinIO Console	http://localhost:9001	Gestión de buckets y archivos
Metabase	http://localhost:3000	Dashboards y BI
PostgreSQL	localhost:5433	Base de datos analítica

### 📝 Notas Técnicas
Spark: Configurado con Hadoop AWS para conexión S3-compatible

MinIO: Totalmente compatible con AWS S3 SDK

PostgreSQL: Usado como data warehouse analítico

Metabase: Se conecta directamente a PostgreSQL para dashboards

### Características del ETL
Validación de datos: Filtra registros incompletos o inválidos

Particionamiento: Organiza datos por año y mes para optimizar consultas

Compresión Snappy: Reduce tamaño de archivos Parquet

Manejo de errores: Incluye validación de entorno y manejo de excepciones

### 🔄 Workflow de Desarrollo
Agregar datos: Colocar archivos CSV en data/bronze/

Ejecutar ETL: Correr el job de Spark

Verificar resultados: Revisar buckets en MinIO y datos en PostgreSQL

Crear dashboards: Usar Metabase para visualizaciones

### 🧮 Flujo resumido del pipeline

Bronze: ingestión de CSV a MinIO (mc)

Silver: transformación con Spark → Parquet (Snappy)

Gold / DWH: carga JDBC a PostgreSQL

BI: análisis en Metabase