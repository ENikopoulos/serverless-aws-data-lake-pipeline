# Serverless AWS Data Lake Pipeline

## Overview

This project implements a **serverless data lake analytics pipeline on AWS** using **Amazon S3**, **AWS Glue**, **Amazon Athena**, and **Power BI**.

The pipeline ingests raw e-commerce CSV files from the Olist dataset into an S3 raw zone, catalogs the data using AWS Glue Crawlers, transforms the raw data with an AWS Glue PySpark ETL job, writes curated datasets back to S3 in Parquet format, catalogs the curated layer, queries the data with Athena, and visualizes business insights in Power BI.

The goal of this project is to demonstrate a practical cloud data engineering workflow using a modern raw-to-curated data lake architecture.

---

## Architecture


```text
Olist CSV Files
      ↓
Amazon S3 - Raw Zone
      ↓
AWS Glue Raw Crawler
      ↓
AWS Glue Data Catalog - Raw Tables
      ↓
AWS Glue PySpark ETL Job
      ↓
Amazon S3 - Curated Parquet Zone
      ↓
AWS Glue Curated Crawler
      ↓
AWS Glue Data Catalog - Curated Tables
      ↓
Amazon Athena SQL Views
      ↓
Power BI Dashboard
```

---

## Tech Stack

* **Amazon S3** — storage for raw and curated data lake zones
* **AWS Glue Crawlers** — automatic schema discovery and metadata cataloging
* **AWS Glue Data Catalog** — metadata layer for raw and curated datasets
* **AWS Glue ETL** — serverless PySpark data transformation
* **PySpark** — data cleaning, transformation, and modeling
* **Amazon Athena** — serverless SQL querying over S3 data
* **Power BI** — dashboarding and business intelligence
* **Parquet** — optimized columnar storage format
* **SQL** — analytics views and data quality checks

---

## Dataset

This project uses the **Olist Brazilian E-Commerce Public Dataset**.

The dataset contains e-commerce order data, including customers, orders, order items, products, payments, and customer reviews.

Main files used:

```text
olist_customers_dataset.csv
olist_orders_dataset.csv
olist_order_items_dataset.csv
olist_order_payments_dataset.csv
olist_order_reviews_dataset.csv
olist_products_dataset.csv
olist_geolocation_dataset.csv
olist_sellers_dataset.csv
product_category_name_translation.csv
```

---

## AWS Services Used

| Service               | Purpose                                                                       |
| --------------------- | ----------------------------------------------------------------------------- |
| Amazon S3             | Stores raw CSV files, curated Parquet files, Glue scripts, and Athena results |
| AWS Glue Crawlers     | Catalog raw and curated datasets                                              |
| AWS Glue Data Catalog | Stores table metadata used by Athena                                          |
| AWS Glue ETL          | Runs the PySpark transformation job                                           |
| Amazon Athena         | Queries curated S3 data using SQL                                             |                                                 |

---

## Data Lake Structure

The project uses a simple raw-to-curated S3 data lake structure.

```text
s3://<bucket-name>/
  raw/
      olist_customers_dataset.csv
      olist_orders_dataset.csv
      olist_order_items_dataset.csv
      olist_order_payments_dataset.csv
      olist_order_reviews_dataset.csv
      olist_products_dataset.csv
      olist_geolocation_dataset.csv
      olist_sellers_dataset.csv
      product_category_name_translation.csv
    
  curated/
      dim_geolocation/
      dim_sellers/
      dim_customers/
      dim_products/
      fact_orders/
      fact_order_items/
      fact_payments/
      fact_reviews/

  scripts/
    olist_curated_etl.py

  athena-results/
  logs/
  tamp/
```

---

## Pipeline Workflow

### 1. Raw Data Ingestion

The original Olist CSV files are uploaded to the S3 raw zone without modification.

Raw data location:

```text
s3://<bucket-name>/raw/
```

Each dataset is stored in a separate folder to make schema discovery and cataloging cleaner.

---

### 2. Raw Data Cataloging

An AWS Glue Crawler scans the raw S3 folders and creates metadata tables in the AWS Glue Data Catalog.

Raw Glue database:

```text
olist_raw
```

The raw catalog contains tables for:

```text
customers
orders
order_items
payments
reviews
products
geolocation
sellers
```

---

### 3. ETL Transformation with AWS Glue

An AWS Glue PySpark job reads the raw catalog tables, transforms the data, and writes curated datasets back to S3.

Glue job:

```text
olist_curated_etl
```

ETL script:

```text
scripts/olist_curated_etl.py
```

## ETL Transformations

The AWS Glue PySpark job performs the following transformations before writing the curated layer:

* Reads raw Olist CSV files from S3 using header inference.
* Handles multiline CSV parsing for the order reviews dataset.
* Enriches the orders dataset by joining customer data and adding `customer_unique_id`.
* Creates a `canceled_with_delivery` flag to identify canceled orders that still have a customer delivery date.
* Adds missing product category translations for categories not covered in the original translation file.
* Enriches the products dataset by joining product category names with their English translations.
* Cleans the geolocation dataset by removing duplicate rows.
* Aggregates geolocation records by zip code prefix to create approximate latitude and longitude centroids.
* Identifies missing customer and seller zip codes from the geolocation table.
* Creates missing geolocation records using city and state information from customers and sellers.
* Builds a curated star-schema-style model with dimension and fact tables.
* Validates primary keys for non-nullness and uniqueness.
* Validates foreign key relationships between fact and dimension tables.
* Applies business-rule checks for non-negative numeric fields, valid review scores, and required order fields.
* Writes curated datasets to S3 in Parquet format.
* Partitions the `fact_orders` table by `order_year` and `order_month`.

Curated output tables:

* `dim_customers`
* `dim_sellers`
* `dim_products`
* `dim_geolocation`
* `fact_orders`
* `fact_order_items`
* `fact_payments`
* `fact_reviews`

---

### 4. Curated Data Storage

The transformed datasets are written to the S3 curated zone in Parquet format.

Curated data location:

```text
s3://<bucket-name>/curated/
```

Curated datasets:

```text
dim_customers
dim_products
dim_geolocation
dim_sellers
fact_orders
fact_order_items
fact_payments
fact_reviews
```

The `fact_orders` table is partitioned by:

```text
purchase_year
purchase_month
```

Example partitioned path:

```text
s3://<bucket-name>/curated/fact_orders/purchase_year=2018/purchase_month=5/
```

---

### 5. Curated Data Cataloging

A second AWS Glue Crawler scans the curated Parquet datasets and creates metadata tables in the curated Glue database.

Curated Glue database:

```text
olist_curated
```

These tables are used by Amazon Athena for SQL analytics.

---

### 6. Analytics Layer with Athena

Amazon Athena queries the curated Parquet datasets directly from S3.

SQL views are created for business analytics and reporting.

SQL file:

```text
sql/athena_views.sql
```

Analytics views:

```text
monthly_revenue
top_10_products
repeat_customers
review_score_percentage
sellers_by_revenue
order_delivery_classification
geolocation_revenue
```

---

## Curated Data Model

The curated layer is modeled into dimension and fact-style datasets.

### Dimension Tables

| Table            | Description                          |
| ---------------  | ------------------------------------ |
| `dim_customers`  | Customer profile and location data   |
| `dim_products`   | Product attributes and category data |
| `dim_sellers`    | Sellers profile and location data    |
| `dim_geolocation`| Geolocation zip codes, lat and lng   |

### Fact Tables

| Table              | Description                                              |
| ------------------ | -------------------------------------------------------- |
| `fact_orders`      | Order-level data, delivery fields, and partition columns |
| `fact_order_items` | Product-level order item details                         |
| `fact_payments`    | Payment method and payment value information             |
| `fact_reviews`     | Customer review scores and review timestamps             |

---

## Athena Analytics Views

| View                       | Description                                                          |
| -------------------------- | -------------------------------------------------------------------- |
| `monthly_revenue`          | Monthly revenue, order count, and average order value                |
| `top_product_categories`     | Top 10 products by revenue, with quantity sold and average price |
| `repeat_customers` | Create customer segments for 1,2,3 and 4+ orders            |
| `review_score`         | Reviews counts and star rating grouping                            |
| `top_sellers_revenue`     | Top sellers by revenue                           |
| `order_delivery_classification`         | Delivery classification Early/On-Time and Late delivery                            |
| `geolocation_seller_revenue`     | Seller revenue by geolocation                           |

---

## Power BI Dashboard

The Power BI dashboard is organized into three main pages.

---

### 1. Business Performance

This page focuses on overall commercial performance.

It includes:

- Total revenue
- Total orders
- Average order value
- Monthly revenue trend
- Revenue by state
- Top product categories by revenue

![Business Performance Dashboard](dashboard/screenshots/Capture_wsl_dashboard.PNG)

---

### 2. Retention & Operational Performance

This page focuses on customer retention and delivery performance.

It includes:

- Customer order frequency segments
- Repeat customer analysis
- Early, on-time, and late delivery classification
- Reviews counts
- Average review score


![Retention and Operational Performance Dashboard](dashboard/screenshots/Capture_wsl_dashboard_2.PNG)


---

### 3. Sellers & Geography

This page focuses on seller performance and geographic distribution.

It includes:

- Top sellers by revenue
- Seller revenue ranking
- Seller location map using latitude and longitude

![Sellers and Geography Dashboard](dashboard/screenshots/Capture_wsl_dashboard_3.PNG)

---

## Repository Structure

```text
serverless-aws-data-lake-pipeline/
  README.md
  glue_jobs/
    olist_curated_etl.py
  sql/
    athena_views.sql
  docs/
    aws_resources.md
    setup_guide.md
  dashboard/
    screenshots/
      Capture_wsl_dashboard_2.PNG
      Capture_wsl_dashboard_3.PNG
      Capture_wsl_dashboard.PNG
  .gitignore
```

---

## Key Features

* Built a serverless cloud data lake using Amazon S3 and AWS Glue
* Implemented separate raw and curated data lake zones
* Cataloged raw and curated datasets using AWS Glue Crawlers
* Developed a PySpark ETL job using AWS Glue
* Converted raw CSV files into curated Parquet datasets
* Modeled the curated layer into fact and dimension-style tables
* Partitioned the `fact_orders` table by purchase year and purchase month
* Queried curated S3 data using Amazon Athena
* Created SQL views for business reporting
* Built a Power BI dashboard for business analytics

---

## Project Status

Version 1 is complete.

Completed:

* Raw data uploaded to Amazon S3
* Raw data cataloged with AWS Glue Crawler
* AWS Glue PySpark ETL job created and executed
* Curated Parquet datasets written to Amazon S3
* `fact_orders` table partitioned by year and month
* Curated data cataloged with AWS Glue Crawler
* Athena queries tested successfully
* Athena analytics views created
* Power BI dashboard created

---

## Future Improvements

Potential improvements for future versions:

* Add incremental loading instead of full overwrite processing
* Add AWS Step Functions for orchestration
* Add scheduled Glue triggers
* Add direct Power BI connection to Athena
* Add Terraform for infrastructure as code
* Add least-privilege IAM policies
* Add AWS Lambda trigger when new raw files arrive in S3
* Add Amazon Redshift as a warehouse layer
* Add automated data quality logging
* Add CI/CD for Glue job deployment

---

## Notes

This project was implemented using the AWS Console for the cloud resources. The ETL script, SQL files, documentation, architecture diagram, and dashboard screenshots are version-controlled in this repository.
