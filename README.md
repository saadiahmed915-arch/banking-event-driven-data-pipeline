# Banking Event-Driven Data Pipeline

An event-driven batch data pipeline on AWS that processes daily banking
transactions end to end — from raw file arrival to SQL reports — with no
manual steps.

## Architecture

Transactions CSV lands in S3 (bronze) -> S3 event triggers Lambda ->
Lambda validates the file and starts the Glue job -> Glue PySpark cleans
and transforms -> Silver Parquet partitioned by transaction date ->
Athena SQL reports (gold).

## What the pipeline does

- Bronze: 300,500 raw transactions and 20,000 customers, including
  500 duplicates, 300 blank account numbers, 200 negative amounts,
  three date formats and inconsistent city names.
- Lambda trigger: S3 object-created event on bronze/transactions/*.csv
  wakes Lambda, which starts the Glue job. No schedule, no manual run.
- Glue transformations: type casting, drop blank/negative rows,
  deduplicate, standardise dates with try_to_date, standardise city
  names, signed amount, amount category, account masking, customer join,
  running balance window function.
- Silver: 299,500 clean rows as Parquet, partitioned by txn_date
  (23 daily partitions), catalogued by a Glue crawler.
- Gold: Athena reports — city-wise, channel-wise, CREDIT vs DEBIT.

## Tech stack

AWS S3, Lambda, Glue (PySpark), Athena, Glue Data Catalog, Python, SQL,
Parquet, medallion architecture.

## Files

- generate_banking_data.py — synthetic banking dataset generator
- glue_bronze_to_silver.py — Glue PySpark ETL job
- lambda_trigger.py — Lambda that starts Glue on file arrival
- athena_queries.sql — gold layer report queries