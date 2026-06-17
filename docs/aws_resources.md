# AWS Resources

## Region
eu-north-1

## S3 Bucket
olist-ecommerce-lake-vangsi15

## S3 Structure
- raw/
- curated/
- scripts/
- athena-results/

## Glue Databases
- olist_raw
- olist_curated

## Glue Crawlers
- olist_raw_crawler
- olist_curated_crawler

## Glue Job
- olist_curated_etl_job

## Athena
Database used:
- olist_curated

## Partitioning
The `fact_orders` table is partitioned by:
- purchase_year
- purchase_month