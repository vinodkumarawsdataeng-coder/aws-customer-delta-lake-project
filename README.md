AWS Customer Data Pipeline using Delta Lake

Project Overview

This project demonstrates how to build a simple data pipeline using AWS services and Delta Lake.

The main objective is to process customer data stored in Amazon S3, perform data cleaning and transformations using AWS Glue and PySpark, and store the processed data in Delta Lake format.

The project also demonstrates how to manage existing and new customer records using Delta Lake MERGE operations.

Technologies Used

Amazon S3 – Data storage

AWS Glue – ETL processing

PySpark – Data transformation

Delta Lake – Transactional data management

Amazon Athena – Data querying

AWS IAM – Access management

Project Workflow

Upload customer CSV files to Amazon S3.

Read source data using AWS Glue and PySpark.

Perform data cleaning and validation.

Remove duplicate customer records.

Create a Delta Lake table in Amazon S3.

Implement incremental data loading using MERGE.

Query the processed data.

Data Structure
