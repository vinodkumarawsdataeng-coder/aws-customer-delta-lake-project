import sys
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import (col,current_timestamp,trim)
from delta.tables import DeltaTable
# --------------------------------------------------
# 1. Initialize Glue and Spark
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. Configure S3 paths
# --------------------------------------------------

source_path = (
    "s3://customer-delta-project-2026/"
    "input/customers/"
)

target_path = (
    "s3://customer-delta-project-2026/"
    "delta/customers/"
)


# --------------------------------------------------
# 3. Read source CSV data
# --------------------------------------------------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(source_path)
)

print("Source customer count:", df.count())

df.show()


# --------------------------------------------------
# 4. Data cleaning and transformation
# --------------------------------------------------

df = (
    df
    .withColumn("name", trim(col("name")))
    .withColumn("city", trim(col("city")))
    .filter(col("customer_id").isNotNull())
    .filter(col("name").isNotNull())
    .filter(col("salary").isNotNull())
    .dropDuplicates(["customer_id"])
    .withColumn("updated_at", current_timestamp())
)

print("Cleaned customer count:", df.count())

df.show()


# --------------------------------------------------
# 5. Create Delta Lake table
# --------------------------------------------------

if not DeltaTable.isDeltaTable(spark, target_path):

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(target_path)

    print("Delta Lake table created successfully")


# --------------------------------------------------
# 6. Incremental loading using MERGE
# --------------------------------------------------

else:

    delta_table = DeltaTable.forPath(
        spark,
        target_path
    )

    (
        delta_table.alias("T")
        .merge(
            df.alias("S"),
            "T.customer_id = S.customer_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print("Delta MERGE completed successfully")


# --------------------------------------------------
# 7. Read final Delta table
# --------------------------------------------------

final_df = (
    spark.read
    .format("delta")
    .load(target_path)
)

print("Final Delta Lake data:")

final_df.show(truncate=False)

print("Total customers:", final_df.count())


# --------------------------------------------------
# 8. Complete Glue job
# --------------------------------------------------

job.commit()
