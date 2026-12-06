# AWS Customer Data Pipeline using Delta Lake

## Project Overview

This project demonstrates how to build a simple data pipeline using AWS services and Delta Lake.

The main objective is to process customer data stored in Amazon S3, perform data cleaning and transformations using AWS Glue and PySpark, and store the processed data in Delta Lake format.

The project also demonstrates how to manage existing and new customer records using Delta Lake MERGE operations.

## Technologies Used

- Amazon S3 – Data storage
- AWS Glue – ETL processing
- PySpark – Data transformation
- Delta Lake – Transactional data management
- Amazon Athena – Data querying
- AWS IAM – Access management

## Project Workflow

1. Upload customer CSV files to Amazon S3.
2. Read source data using AWS Glue and PySpark.
3. Perform data cleaning and validation.
4. Remove duplicate customer records.
5. Create a Delta Lake table in Amazon S3.
6. Implement incremental data loading using MERGE.
7. Query the processed data.

## Data Structure

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| name | Customer name |
| city | Customer location |
| salary | Customer salary |

## Delta Lake Operations

The project covers:

- Delta table creation
- ACID transactions
- INSERT operations
- UPDATE operations
- MERGE operations
- Incremental data processing

## Expected Outcome

A customer data pipeline that processes source CSV files and maintains customer records in Delta Lake format using AWS services.

## Learning Objectives

This project provides practical experience with AWS Glue, Amazon S3, PySpark and Delta Lake integration, including incremental data processing and data management.

## Project Status

Hands-on implementation in progress.
