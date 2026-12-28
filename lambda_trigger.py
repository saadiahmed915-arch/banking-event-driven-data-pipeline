import boto3
import urllib.parse

glue = boto3.client("glue")

GLUE_JOB = "banking-bronze-to-silver"


def lambda_handler(event, context):
    # Extract bucket and file name from the S3 event
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
    print(f"New file arrived: s3://{bucket}/{key}")

    # Only trigger Glue for transaction CSV files in the bronze layer
    if not key.startswith("bronze/transactions/") or not key.endswith(".csv"):
        print("Not a transactions file, skipping.")
        return {"status": "skipped", "key": key}

    # Start the Glue ETL job
    response = glue.start_job_run(JobName=GLUE_JOB)
    run_id = response["JobRunId"]
    print(f"Glue job started: {GLUE_JOB}, run id: {run_id}")
    return {"status": "started", "job": GLUE_JOB, "run_id": run_id}