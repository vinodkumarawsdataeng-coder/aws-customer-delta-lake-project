# AWS Customer Data Pipeline Using Delta Lake
## Implementation Steps

This document explains the step-by-step implementation of the customer data pipeline using AWS services, PySpark and Delta Lake.

## Step 1: Create Amazon S3 Bucket

Created an S3 bucket to store source customer data and processed Delta Lake tables.

**Bucket Name:** `customer-delta-project-2026`

The bucket is used as the central storage location for the pipeline.

## Step 2: Create S3 Folder Structure

Created the following folder structure inside the S3 bucket:

```text
customer-delta-project-2026/
│
├── input/
│   └── customers/
│
├── delta/
│   └── customers/
│
└── scripts/
```

**Folder purpose:**
- `input/customers/` – Stores incoming customer CSV files.
- `delta/customers/` – Stores processed Delta Lake data.
- `scripts/` – Stores processing scripts.

## Step 3: Prepare Customer Source Data

Created a sample CSV file named `customers.csv`.

Sample records:

| customer_id | name | city | salary |
|---|---|---|---|
| 101 | Rahul | Hyderabad | 30000 |
| 102 | Priya | Bangalore | 40000 |
| 103 | Kumar | Chennai | 35000 |
| 104 | Anil | Mumbai | 45000 |
| 105 | Sneha | Pune | 50000 |

Uploaded the CSV file to:

```text
s3://customer-delta-project-2026/input/customers/
```

## Step 4: Create AWS Glue Job

Created an AWS Glue Spark job to process customer data using PySpark.

**Job Configuration:**

| Property | Value |
|---|---|
| Job Name | customer_delta_job |
| Glue Version | 5.0 |
| Job Type | Spark |
| Language | Python |
| Worker Type | G.1X |
| Number of Workers | 2 |
| Data Lake Format | Delta |

Configured Delta Lake support using AWS Glue's native Delta integration.

Also configured the required IAM permissions for reading and writing data in Amazon S3.

## Step 5: Develop PySpark ETL Script

Created a PySpark script to process customer data.

The script includes:

- Reading customer CSV files from S3.
- Creating Spark DataFrames.
- Cleaning customer records.
- Removing duplicate customer IDs.
- Validating mandatory columns.
- Writing processed data in Delta Lake format.

**Script Location:**

```text
scripts/customer_delta_job.py
```

## Step 6: Create Delta Lake Table

The processed customer data is stored in Delta Lake format in Amazon S3.

**Target Location:**

```text
s3://customer-delta-project-2026/delta/customers/
```

Delta Lake maintains transaction log information inside the `_delta_log` directory.

## Step 7: Implement Incremental Loading

Implement Delta Lake MERGE operations to process incoming customer records.

The pipeline identifies existing customers using `customer_id`.

- Existing customers are updated.
- New customers are inserted.
- Unchanged customer records are retained.

## Step 8: Validate Delta Lake Data

Validate the processed data by reading the Delta table using PySpark.

Check:
- Total customer records.
- Duplicate customer IDs.
- Updated customer information.
- Newly inserted customer records.

## Step 9: Query Processed Data

Use Amazon Athena as the planned analytics layer to query the Delta Lake table, subject to compatible table registration and supported Delta features.

## Step 10: Project Completion

The final objective is to build a simple AWS data pipeline that demonstrates data ingestion, transformation, Delta Lake storage and incremental data processing.

**Project Status:** Implementation in progress.

