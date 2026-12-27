
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    DateType
)
from pyspark.sql.functions import col

# --------------------------------------------------
# 1. Read job arguments
# --------------------------------------------------

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "INPUT_TYPE", "INPUT_PATH"]
)

input_type = args["INPUT_TYPE"].upper()
input_path = args["INPUT_PATH"]

# --------------------------------------------------
# 2. Initialize Glue and Spark
# --------------------------------------------------

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

print(f"Input type: {input_type}")
print(f"Input path: {input_path}")

# --------------------------------------------------
# 3. Define common schema
# --------------------------------------------------

sales_schema = StructType([
    StructField("orderid", LongType(), True),
    StructField("customer", StringType(), True),
    StructField("product", StringType(), True),
    StructField("qty", LongType(), True),
    StructField("price", LongType(), True),
    StructField("totalamount", LongType(), True),
    StructField("ingestion_date", DateType(), True)
])

# --------------------------------------------------
# 4. Read CSV or Parquet
# --------------------------------------------------

if input_type == "DELTA":

    print("Reading Delta CSV file...")

    sales_df = spark.read \
        .option("header", "true") \
        .schema(sales_schema) \
        .csv(input_path)

elif input_type == "PARQUET":

    print("Reading transformed Parquet data...")

    sales_df = spark.read \
        .option(
            "basePath",
            "s3://dinesh-sales-etl-project-2026/output/sales_parquet/"
        ) \
        .parquet(input_path)

    # Standardize column names
    sales_df = sales_df.toDF(
        *[column.lower() for column in sales_df.columns]
    )

    # Select required columns and enforce target data types
    sales_df = sales_df.select(
        col("orderid").cast("long").alias("orderid"),
        col("customer").cast("string").alias("customer"),
        col("product").cast("string").alias("product"),
        col("qty").cast("long").alias("qty"),
        col("price").cast("long").alias("price"),
        col("totalamount").cast("long").alias("totalamount"),
        col("ingestion_date").cast("date").alias("ingestion_date")
    )

else:
    raise ValueError(
        f"Unsupported INPUT_TYPE: {input_type}"
    )

# --------------------------------------------------
# 5. Validate input data
# --------------------------------------------------

sales_df.printSchema()

record_count = sales_df.count()

print(f"Input record count: {record_count}")

if record_count == 0:
    print("No records found. Skipping Iceberg MERGE.")
    job.commit()
    sys.exit(0)

# --------------------------------------------------
# 6. Register temporary view
# --------------------------------------------------

sales_df.createOrReplaceTempView("sales_source")

# --------------------------------------------------
# 7. MERGE into Iceberg table
# --------------------------------------------------

spark.sql("""
    MERGE INTO glue_catalog.sales_etl_db.sales_iceberg AS target

    USING sales_source AS source

    ON target.orderid = source.orderid

    WHEN MATCHED THEN
        UPDATE SET
            target.customer = source.customer,
            target.product = source.product,
            target.qty = source.qty,
            target.price = source.price,
            target.totalamount = source.totalamount,
            target.ingestion_date = source.ingestion_date

    WHEN NOT MATCHED THEN
        INSERT (
            orderid,
            customer,
            product,
            qty,
            price,
            totalamount,
            ingestion_date
        )
        VALUES (
            source.orderid,
            source.customer,
            source.product,
            source.qty,
            source.price,
            source.totalamount,
            source.ingestion_date
        )
""")

print("Iceberg MERGE completed successfully.")

# --------------------------------------------------
# 8. Commit Glue job
# --------------------------------------------------

job.commit()

print("Glue job completed successfully.")
