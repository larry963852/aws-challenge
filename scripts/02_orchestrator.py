"""Orquestador local que simula AWS Step Functions Map state"""
import os
import json
import time
import subprocess
import boto3
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
AUDIT_PREFIX = "audit/runs"

s3_client = boto3.client("s3")


def run_command(command, cwd=None):
    """Ejecuta comando shell y retorna codigo + salida"""
    try:
        result = subprocess.run(
            command, cwd=cwd, shell=True, check=True,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        return 0, result.stdout
    except subprocess.CalledProcessError as e:
        return e.returncode, e.stderr


def upload_audit_log(run_id, date_str, status, details):
    """Sube JSON de auditoria a S3 (equivalente a WriteAudit en Step Functions)"""
    audit_data = {
        "run_id": run_id,
        "dt": date_str,
        "status": status,
        "timestamp": datetime.now().isoformat(),
        "details": details
    }
    
    key = f"{AUDIT_PREFIX}/{run_id}/{date_str}.json"
    print(f"Audit log -> s3://{S3_BUCKET}/{key}")
    
    try:
        s3_client.put_object(
            Bucket=S3_BUCKET, Key=key,
            Body=json.dumps(audit_data, indent=2),
            ContentType="application/json"
        )
    except Exception as e:
        print(f"Error subiendo audit: {e}")

def orchestrate_runs(dates_to_process, max_concurrency=1):
    """Simula Map state de Step Functions con procesamiento por fecha"""
    run_id = f"run-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
    print(f"Run ID: {run_id}")
    print(f"Fechas a procesar: {dates_to_process}")
    
    results = []
    
    for dt in dates_to_process:
        print(f"\n--- Procesando {dt} ---")
        start_time = time.time()
        
        cmd = f"uv run scripts/01_etl_job.py {dt}"
        exit_code, output = run_command(cmd)
        duration = round(time.time() - start_time, 2)
        
        # Extraer metricas del output
        job_metrics = {}
        for line in output.split("\n"):
            if line.startswith("METRICS_JSON:"):
                try:
                    job_metrics = json.loads(line.replace("METRICS_JSON:", "").strip())
                except:
                    pass
        
        if exit_code == 0:
            status = "SUCCEEDED"
            details = {"duration_seconds": duration, "metrics": job_metrics}
            print(f"OK - {duration}s")
        else:
            status = "FAILED"
            details = {"duration_seconds": duration, "error": output}
            print(f"FAILED - {output}")
            
        upload_audit_log(run_id, dt, status, details)
        results.append({"dt": dt, "status": status})
    
    # Resumen final
    succeeded = sum(1 for r in results if r["status"] == "SUCCEEDED")
    print(f"\nResumen: {succeeded}/{len(results)} exitosos")
    return results

if __name__ == "__main__":
    # Input: lista de fechas (simula $.dates del Step Functions)
    fechas = ["2026-01-05", "2026-01-06", "2026-01-07"]
    orchestrate_runs(fechas)
