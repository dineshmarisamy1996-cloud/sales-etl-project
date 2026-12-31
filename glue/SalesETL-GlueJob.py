import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame
from pyspark.sql import functions as SqlFuncs
import re

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(
    sys.argv,
    ['JOB_NAME', 'SOURCE_FILE','INGESTION_DATE']
)

source_file = args['SOURCE_FILE']
ingestion_date = args['INGESTION_DATE']
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# CI/CD Deployment Verification
print("========================================")
print("CI/CD TEST: Updated Glue Script Deployed")
print("Deployment Version: V2")
print("========================================")

# Read only the CSV file passed by Lambda / Step Functions
source_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(source_file)
    
# Standardize column names
source_df = source_df.toDF(
    *[c.strip() for c in source_df.columns]
)

print("CSV COLUMN NAMES:", source_df.columns)

# Convert Spark DataFrame to Glue DynamicFrame
AWSGlueDataCatalog_node1789787832621 = DynamicFrame.fromDF(
    source_df,
    glueContext,
    "AWSGlueDataCatalog_node1789787832621"
)

# Script generated for node Drop Duplicates
DropDuplicates_node1789788447006 =  DynamicFrame.fromDF(AWSGlueDataCatalog_node1789787832621.toDF().dropDuplicates(["OrderID"]), glueContext, "DropDuplicates_node1789788447006")

# Script generated for node Filter Valid Customer Product
FilterValidCustomerProduct_node1789789090965 = Filter.apply(
    frame=DropDuplicates_node1789788447006,
    f=lambda row: (
        row["Customer"] is not None
        and row["Product"] is not None
        and bool(re.match(r".+", row["Customer"].strip()))
        and bool(re.match(r".+", row["Product"].strip()))
    ),
    transformation_ctx="FilterValidCustomerProduct_node1789789090965"
)

print("========== FILTER OUTPUT CHECK ==========")

filter_output_df = FilterValidCustomerProduct_node1789789090965.toDF()

print("Columns:", filter_output_df.columns)

filter_output_df.printSchema()

filter_output_df.show(5, truncate=False)

print("=========================================")

# Script generated for node Replace Null Qty Price
SqlQuery54 = '''
SELECT
    OrderID,
    Customer,
    Product,
    COALESCE(Qty, 0) AS Qty,
    COALESCE(Price, 0) AS Price
FROM sales
'''
ReplaceNullQtyPrice_node1789790643842 = sparkSqlQuery(glueContext, query = SqlQuery54, mapping = {"sales":FilterValidCustomerProduct_node1789789090965}, transformation_ctx = "ReplaceNullQtyPrice_node1789790643842")

# Script generated for node Calculate TotalAmount
SqlQuery55 = '''
SELECT
    OrderID,
    Customer,
    Product,
    Qty,
    Price,
    Qty * Price AS TotalAmount
FROM sales
'''
CalculateTotalAmount_node1789790971358 = sparkSqlQuery(glueContext, query = SqlQuery55, mapping = {"sales":ReplaceNullQtyPrice_node1789790643842}, transformation_ctx = "CalculateTotalAmount_node1789790971358")

# Script generated for node Filter Valid Qty Price
FilterValidQtyPrice_node1789912451368 = Filter.apply(frame=CalculateTotalAmount_node1789790971358, f=lambda row: (row["Qty"] > 0 and row["Price"] > 0), transformation_ctx="FilterValidQtyPrice_node1789912451368")

# Add ingestion_date dynamically from Lambda argument

Addingestion_date_node1789979150142 = DynamicFrame.fromDF(
    FilterValidQtyPrice_node1789912451368.toDF().withColumn(
        "ingestion_date",
        SqlFuncs.to_date(
            SqlFuncs.lit(ingestion_date),
            "yyyy-MM-dd"
        )
    ),
    glueContext,
    "Addingestion_date_node1789979150142"
)

# Convert numeric columns to BIGINT (LongType)

final_df = Addingestion_date_node1789979150142.toDF()

final_df = final_df.withColumn(
    "OrderID", SqlFuncs.col("OrderID").cast("long")
).withColumn(
    "Qty", SqlFuncs.col("Qty").cast("long")
).withColumn(
    "Price", SqlFuncs.col("Price").cast("long")
).withColumn(
    "TotalAmount", SqlFuncs.col("TotalAmount").cast("long")
)

print("========== FINAL SCHEMA CHECK ==========")
final_df.printSchema()
print("=========================================")

# Convert DataFrame back to DynamicFrame
FinalOutput = DynamicFrame.fromDF(
    final_df,
    glueContext,
    "FinalOutput"
)

# Script generated for node Amazon S3
AmazonS3_node1789791193767 = glueContext.getSink(path="s3://dinesh-sales-etl-project-2026/output/sales_parquet/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=["ingestion_date"], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1789791193767")
AmazonS3_node1789791193767.setCatalogInfo(catalogDatabase="sales_etl_db",catalogTableName="sales_parquet")
AmazonS3_node1789791193767.setFormat("glueparquet", compression="snappy")
AmazonS3_node1789791193767.writeFrame(FinalOutput)
job.commit()