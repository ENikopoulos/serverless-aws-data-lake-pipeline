# Setup Guide

This guide explains how to reproduce the Serverless AWS Data Lake Pipeline.

## Prerequisites

* AWS account
* Amazon S3 access
* AWS Glue access
* Amazon Athena access
* Power BI Desktop
* Olist Brazilian E-Commerce dataset
* Basic knowledge of AWS Console, PySpark, and SQL

---

## 1. Create S3 Bucket Structure

Create an S3 bucket and use the following folder structure:

```text
s3://<bucket-name>/
  raw/
  curated/
  scripts/
  athena-results/
  logs/
  temp/
```

Upload the raw Olist CSV files into the raw zone:

```text
s3://<bucket-name>/raw/
```

Required files:

```text
olist_customers_dataset.csv
olist_sellers_dataset.csv
olist_order_items_dataset.csv
olist_products_dataset.csv
olist_geolocation_dataset.csv
product_category_name_translation.csv
olist_orders_dataset.csv
olist_order_payments_dataset.csv
olist_order_reviews_dataset.csv
```

---

## 2. Create AWS Glue Databases

Create two Glue databases:

```text
olist_raw
olist_curated
```

`olist_raw` stores metadata for the raw CSV files.

`olist_curated` stores metadata for the transformed Parquet datasets.

---

## 3. Create Raw Glue Crawler

Create a Glue crawler for the raw zone.

Example configuration:

```text
Crawler name: olist_raw_crawler
Data source: s3://<bucket-name>/raw/
Target database: olist_raw
Schedule: On demand
```

Run the crawler and verify that raw tables are created in the Glue Data Catalog.

---

## 4. Upload Glue ETL Script

Upload the ETL script to S3:

```text
s3://<bucket-name>/scripts/olist_curated_etl.py
```

The script is also stored in this repository:

```text
glue_jobs/olist_curated_etl.py
```

---

## 5. Create AWS Glue ETL Job

Create a Glue Spark job using the uploaded script.

Example configuration:

```text
Job name: olist_curated_etl_job
Job type: Spark
Language: Python
Script path: s3://<bucket-name>/scripts/olist_curated_etl.py
Worker type: G.1X
Number of workers: 2
```

Add the following job parameters:

```text
--RAW_BUCKET_PATH       s3://<bucket-name>/raw/olist
--CURATED_BUCKET_PATH   s3://<bucket-name>/curated/olist
```

Run the job.

After a successful run, curated Parquet files should be written under:

```text
s3://<bucket-name>/curated/
```

Expected output tables:

```text
dim_customers
dim_sellers
dim_products
dim_geolocation
fact_orders
fact_order_items
fact_payments
fact_reviews
```

The `fact_orders` table is partitioned by:

```text
order_year
order_month
```

---

## 6. Create Curated Glue Crawler

Create a second Glue crawler for the curated zone.

Example configuration:

```text
Crawler name: olist_curated_crawler
Data source: s3://<bucket-name>/curated/
Target database: olist_curated
Schedule: On demand
```

Run the crawler and verify that curated tables are created in the Glue Data Catalog.

---

## 7. Configure Athena

Open Amazon Athena and set the query result location:

```text
s3://<bucket-name>/athena-results/
```

Select the curated database:

```text
olist_curated
```

Test the curated tables:

```sql
SELECT * FROM fact_orders LIMIT 10;
```

---

## 8. Create Athena Views

Run the SQL queries from:

```text
sql/athena_views.sql
```

These create analytics views such as:

```text
monthly_revenue
top_product_categories
repeat_customers
review_score
top_sellers_revenue
order_delivery_classification
geolocation_seller_revenue
```
---

## 9. Create Power BI Dashboard

Use the Athena analytics views as the reporting layer.

For the simple version, export Athena query results as CSV and import them into Power BI.

---

## Notes

This project was created using the AWS Console.

The repository stores the ETL script, SQL queries, documentation, architecture diagram, and dashboard screenshots. It does not store raw data files, AWS credentials, account IDs, or private S3 URLs.
