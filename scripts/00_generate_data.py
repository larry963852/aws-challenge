"""Generador de datos de prueba con duplicados intencionales"""
import csv
import io
import os
import random
import boto3
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
REGION = os.getenv("AWS_REGION", "us-east-2")

s3_client = boto3.client("s3", region_name=REGION)


def generate_sales_data(num_records=100, date_str="2026-01-08"):
    """Genera datos de ventas con ~10% de duplicados para probar deduplicacion"""
    data = []
    currencies = ["USD", "PEN", "EUR"]
    
    for i in range(num_records):
        event_id = f"evt_{i}_{random.randint(1000, 9999)}"
        base_ts = datetime.strptime(date_str, "%Y-%m-%d") + timedelta(
            hours=random.randint(0, 23), minutes=random.randint(0, 59)
        )
        
        row = {
            "event_id": event_id,
            "event_ts": base_ts.isoformat(),
            "customer_id": f"cust_{random.randint(1, 50)}",
            "product_id": f"prod_{random.randint(1, 20)}",
            "quantity": random.randint(1, 5),
            "unit_price": round(random.uniform(10.0, 500.0), 2),
            "currency": random.choice(currencies),
            "source_system": "WEB",
            "dt": date_str
        }
        data.append(row)
        
        # Inyectar duplicado cada 10 registros (timestamp anterior, se debe descartar)
        if i % 10 == 0:
            dup = row.copy()
            dup["event_ts"] = (base_ts - timedelta(minutes=random.randint(1, 60))).isoformat()
            dup["quantity"] = 1
            data.append(dup)

    return data

def upload_to_s3(data, date_str):
    """Sube CSV a S3 en estructura raw/sales/dt=YYYY-MM-DD/"""
    csv_buffer = io.StringIO()
    fieldnames = ["event_id", "event_ts", "customer_id", "product_id", 
                  "quantity", "unit_price", "currency", "source_system", "dt"]
    writer = csv.DictWriter(csv_buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(data)
    
    key = f"raw/sales/dt={date_str}/sales_events_{date_str.replace('-', '')}.csv"
    
    try:
        s3_client.put_object(Bucket=S3_BUCKET, Key=key, Body=csv_buffer.getvalue())
        print(f"{len(data)} registros -> s3://{S3_BUCKET}/{key}")
    except Exception as e:
        print(f"Error: {e}")


if __name__ == "__main__":
    if not S3_BUCKET:
        print("Error: S3_BUCKET_NAME no configurado")
        exit(1)
    
    dates = ["2026-01-05", "2026-01-06", "2026-01-07"]
    
    for dt in dates:
        sales_data = generate_sales_data(num_records=50, date_str=dt)
        upload_to_s3(sales_data, dt)
    
    print("Generacion completada")
