"""Inicializa esquema en RDS PostgreSQL"""
import os
import json
import psycopg2
import boto3
from dotenv import load_dotenv

load_dotenv()


def get_db_password():
    """Obtiene password desde env o Secrets Manager"""
    pwd = os.getenv("RDS_PASSWORD")
    if pwd and pwd != "PASSWORD":
        return pwd
    
    secret_arn = os.getenv("RDS_SECRET_ARN")
    if not secret_arn:
        print("No se encontro RDS_PASSWORD ni RDS_SECRET_ARN")
        return None

    client = boto3.client("secretsmanager", region_name=os.getenv("AWS_REGION", "us-east-2"))
    try:
        response = client.get_secret_value(SecretId=secret_arn)
        return json.loads(response["SecretString"]).get("password")
    except Exception as e:
        print(f"Error obteniendo secreto: {e}")
        return None


def run_sql_file(filename, conn):
    with open(filename, "r") as f:
        sql = f.read()
    with conn.cursor() as cur:
        cur.execute(sql)
        conn.commit()
    print(f"Ejecutado: {filename}")

if __name__ == "__main__":
    host = os.getenv("RDS_HOST")
    port = os.getenv("RDS_PORT", "5432")
    dbname = os.getenv("RDS_DB_NAME", "postgres")
    user = os.getenv("RDS_USER", "postgres")
    password = get_db_password()
    
    if not password:
        print("Error: No se pudo obtener password de BD")
        exit(1)
    
    print(f"Conectando a {host}:{port}/{dbname}...")
    try:
        conn = psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)
        run_sql_file("infrastructure/rds_schema.sql", conn)
        conn.close()
        print("Esquema inicializado correctamente")
    except Exception as e:
        print(f"Error: {e}")
        exit(1)
