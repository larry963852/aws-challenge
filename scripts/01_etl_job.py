"""ETL Job: S3 Raw -> Transformacion PySpark -> S3 Curated + RDS PostgreSQL"""
import sys
import os
import json
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, to_timestamp, lit
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from dotenv import load_dotenv

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
S3_PREFIX_RAW = f"s3a://{S3_BUCKET}/raw/sales"
S3_PREFIX_CURATED = f"s3a://{S3_BUCKET}/curated/sales"
S3_PREFIX_REJECTS = f"s3a://{S3_BUCKET}/rejects/sales"  # Registros invalidos

RDS_HOST = os.getenv("RDS_HOST")
RDS_PORT = os.getenv("RDS_PORT", "5432")
RDS_DB = os.getenv("RDS_DB_NAME", "postgres")
RDS_USER = os.getenv("RDS_USER", "postgres")


def get_db_password():
    """Obtiene credenciales desde env o Secrets Manager (sin hardcodear)"""
    pwd = os.getenv("RDS_PASSWORD")
    if pwd and pwd != "PASSWORD":
        return pwd
    
    secret_arn = os.getenv("RDS_SECRET_ARN")
    if not secret_arn:
        return None
    
    client = boto3.client("secretsmanager", region_name=os.getenv("AWS_REGION", "us-east-2"))
    response = client.get_secret_value(SecretId=secret_arn)
    return json.loads(response["SecretString"]).get("password")

def get_spark_session(app_name="SalesETL"):
    """Sesion Spark con drivers S3 y PostgreSQL"""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .getOrCreate()
    )

def process_date(spark, target_date, rds_password):
    """Pipeline ETL completo para una particion (fecha)"""
    
    # Esquema explicito - no inferimos en produccion
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("dt", StringType(), True)
    ])

    input_path = f"{S3_PREFIX_RAW}/dt={target_date}/*.csv"
    print(f"Procesando {target_date} desde {input_path}")
    
    try:
        df_raw = spark.read.option("header", "true").schema(schema).csv(input_path)
    except Exception as e:
        print(f"Error leyendo datos de {target_date}: {e}")
        return None
    
    count_raw = df_raw.count()

    # Normalizacion de tipos
    df_transformed = (
        df_raw
        .withColumn("event_ts", to_timestamp(col("event_ts")))
        .withColumn("quantity", col("quantity").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("decimal(10,2)"))
        .withColumn("dt", lit(target_date).cast("date"))
    )
    
    # Validaciones: quantity > 0, unit_price >= 0, event_id obligatorio
    valid_condition = (col("quantity") > 0) & (col("unit_price") >= 0) & (col("event_id").isNotNull())
    df_valid = df_transformed.filter(valid_condition)
    df_rejects = df_transformed.filter(~valid_condition)
    
    count_valid = df_valid.count()
    count_rejects = df_rejects.count()
    
    # Guardar rechazados en S3 para revision
    if count_rejects > 0:
        rejects_path = f"{S3_PREFIX_REJECTS}/dt={target_date}"
        df_rejects.write.mode("overwrite").parquet(rejects_path)
        print(f"Registros rechazados: {count_rejects} -> {rejects_path}")

    # Deduplicacion: quedarse con el registro mas reciente por event_id
    w = Window.partitionBy("event_id").orderBy(col("event_ts").desc())
    df_deduped = df_valid.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")
    count_final = df_deduped.count()
        
    # Escritura Parquet particionado en capa curated
    curated_path = f"{S3_PREFIX_CURATED}/dt={target_date}"
    df_deduped.write.mode("overwrite").parquet(curated_path)
    print(f"Curated: {count_final} registros -> {curated_path}")
    
    # Carga a RDS: staging + upsert para idempotencia
    jdbc_url = f"jdbc:postgresql://{RDS_HOST}:{RDS_PORT}/{RDS_DB}"
    jdbc_props = {"user": RDS_USER, "password": rds_password, "driver": "org.postgresql.Driver"}
    
    df_deduped.write.mode("append").jdbc(url=jdbc_url, table="staging_sales", properties=jdbc_props)
        
    # Upsert: INSERT ON CONFLICT garantiza idempotencia
    upsert_sql = f"""
    INSERT INTO sales_fact (event_id, event_ts, customer_id, product_id, quantity, unit_price, currency, source_system, dt)
    SELECT DISTINCT event_id, event_ts, customer_id, product_id, quantity, unit_price, currency, source_system, dt
    FROM staging_sales WHERE dt = '{target_date}'
    ON CONFLICT (event_id) DO UPDATE SET 
        event_ts = EXCLUDED.event_ts,
        quantity = EXCLUDED.quantity,
        unit_price = EXCLUDED.unit_price,
        loaded_at = CURRENT_TIMESTAMP;
    DELETE FROM staging_sales WHERE dt = '{target_date}';
    """
    
    import psycopg2
    try:
        conn = psycopg2.connect(host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB, user=RDS_USER, password=rds_password)
        with conn.cursor() as cur:
            cur.execute(upsert_sql)
            conn.commit()
        conn.close()
        print(f"Upsert completado para {target_date}")
    except Exception as e:
        print(f"Error en upsert: {e}")
        raise e
    
    # Metricas para CloudWatch (capturadas del stdout)
    metrics = {
        "rows_read": count_raw,
        "rows_valid": count_valid,
        "rows_rejected": count_rejects,
        "rows_final": count_final,
        "status": "SUCCESS"
    }
    print(f"METRICS_JSON:{json.dumps(metrics)}")
    return metrics

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: 01_etl_job.py <YYYY-MM-DD>")
        sys.exit(1)
    
    date_arg = sys.argv[1]
    rds_password = get_db_password()
    
    if not rds_password:
        print("Error: No se encontraron credenciales RDS")
        sys.exit(1)

    spark = get_spark_session()
    process_date(spark, date_arg, rds_password)
    spark.stop()
