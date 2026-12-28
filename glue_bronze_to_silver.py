import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import (
    col, trim, upper, when, to_date, coalesce,
    concat, lit, substring, row_number, sum as spark_sum
)
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BUCKET = "banking-event-pipeline-ahmed-2026"
BRONZE_TXN = f"s3://{BUCKET}/bronze/transactions/"
BRONZE_CUST = f"s3://{BUCKET}/bronze/customers/"
SILVER = f"s3://{BUCKET}/silver/transactions/"

# 1) Read raw bronze files (kachcha data)
txn = spark.read.option("header", True).csv(BRONZE_TXN)
cust = spark.read.option("header", True).csv(BRONZE_CUST)
print(f"Bronze transactions: {txn.count()}")
print(f"Bronze customers: {cust.count()}")

# 2) Type fix: amount ko number banao
txn = txn.withColumn("amount", col("amount").cast("double"))

# 3) Safai: khali account aur negative amount hatao
txn = txn.filter(
    col("account_number").isNotNull()
    & (trim(col("account_number")) != "")
    & (col("amount") >= 0)
)

# 4) Duplicate hatao: har transaction_id sirf ek baar
txn = txn.dropDuplicates(["transaction_id"])

# 5) Date ek format me: 3 format aaye the, sab yyyy-MM-dd
from pyspark.sql.functions import expr

txn = txn.withColumn(
    "txn_date",
    coalesce(
        expr("try_to_date(transaction_date, 'yyyy-MM-dd')"),
        expr("try_to_date(transaction_date, 'dd/MM/yyyy')"),
        expr("try_to_date(transaction_date, 'dd-MMM-yyyy')"),
    ),
)

# 6) City ek roop me: HYD/Hyderabad/hyderabad -> Hyderabad
txn = txn.withColumn(
    "branch_city_clean",
    when(upper(col("branch_city")).isin("HYD", "HYDERABAD"), "Hyderabad")
    .when(upper(col("branch_city")).isin("BOM", "MUMBAI"), "Mumbai")
    .when(upper(col("branch_city")).isin("DEL", "DELHI"), "Delhi")
    .when(upper(col("branch_city")).isin("BLR", "BENGALURU"), "Bengaluru")
    .when(upper(col("branch_city")).isin("CHENNAI"), "Chennai")
    .otherwise(col("branch_city")),
)

# 7) Signed amount: CREDIT +, DEBIT -
txn = txn.withColumn(
    "signed_amount",
    when(col("transaction_type") == "CREDIT", col("amount"))
    .otherwise(-col("amount")),
)

# 8) Amount category: chhota, bada, bahut bada
txn = txn.withColumn(
    "amount_category",
    when(col("amount") < 10000, "SMALL")
    .when(col("amount") < 100000, "MEDIUM")
    .otherwise("LARGE"),
)

# 9) Account masking: poora number mat dikhao
txn = txn.withColumn(
    "account_masked",
    concat(lit("****"), substring(col("account_number"), -4, 4)),
)

# 10) Customers se JOIN: naam aur account type lao
silver = txn.join(
    cust.select("account_number", "customer_name", "account_type"),
    on="account_number",
    how="left",
)

# 11) Running balance: har account ka chalta balance
w = Window.partitionBy("account_number").orderBy("txn_date", "transaction_id")
silver = silver.withColumn(
    "running_balance", spark_sum("signed_amount").over(w)
)

# 12) Silver me likho: Parquet, date partition ke saath
final = silver.select(
    "transaction_id", "account_number", "account_masked",
    "customer_name", "account_type", "txn_date",
    "transaction_type", "amount", "signed_amount",
    "amount_category", "branch_city_clean", "channel",
    "running_balance",
)
print(f"Silver rows: {final.count()}")
final.write.mode("overwrite").partitionBy("txn_date").parquet(SILVER)
print("Silver written to", SILVER)

job.commit()