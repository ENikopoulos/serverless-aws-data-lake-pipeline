import sys
from functools import reduce
from operator import or_

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType


args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "RAW_BUCKET_PATH",
        "CURATED_BUCKET_PATH",
    ],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

RAW_PATH = args["RAW_BUCKET_PATH"].rstrip("/")
CURATED_PATH = args["CURATED_BUCKET_PATH"].rstrip("/")

# Read files

def read_csv(path, multiline=False):
    reader = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
    )

    if multiline:
        reader = (
            reader
            .option("multiLine", True)
            .option("quote", '"')
            .option("escape", '"')
        )

    return reader.csv(path)


customers = read_csv(f"{RAW_PATH}/olist_customers_dataset.csv")
sellers = read_csv(f"{RAW_PATH}/olist_sellers_dataset.csv")
order_items = read_csv(f"{RAW_PATH}/olist_order_items_dataset.csv")
products = read_csv(f"{RAW_PATH}/olist_products_dataset.csv")
geolocation = read_csv(f"{RAW_PATH}/olist_geolocation_dataset.csv")
english_translation = read_csv(f"{RAW_PATH}/product_category_name_translation.csv")
orders = read_csv(f"{RAW_PATH}/olist_orders_dataset.csv")
order_payments = read_csv(f"{RAW_PATH}/olist_order_payments_dataset.csv")
order_reviews = read_csv(f"{RAW_PATH}/olist_order_reviews_dataset.csv", multiline=True)


# Transformations

# Add customer_unique_id to orders table (Denormalization)

orders = orders.join(customers.select('customer_id', 'customer_unique_id'), on = 'customer_id', how = 'inner')

# Flag cancelled orders with a delivery date

orders = orders.withColumn(
    'canceled_with_delivery',
    F.when(
        (F.col('order_status') == 'canceled') &
        (F.col('order_delivered_customer_date').isNotNull()),
        F.lit(1)
    ).otherwise(F.lit(0))
)

# Add missing values to english translation table

new_rows = spark.createDataFrame(
    [
        ('portateis_cozinha_e_preparadores_de_alimentos', 'portable_kitchen_appliances_and_food_processors'),
        ('pc_gamer', 'pc_gamer')
    ],
    ['product_category_name', 'product_category_name_english']
)

english_translation = english_translation.unionByName(new_rows)

# Merge the products table with the english translations

products = products.join(english_translation, on = 'product_category_name', how = 'left')

# Geolocation table transformations

geolocation = geolocation.dropDuplicates()  # Drop exact duplicates

# Create approximate centroid coordinates

geolocation = geolocation.groupBy("geolocation_zip_code_prefix").agg(
    F.mean("geolocation_lat").alias("geolocation_lat"),
    F.mean("geolocation_lng").alias("geolocation_lng"),
    F.first("geolocation_city").alias("geolocation_city"),
    F.first("geolocation_state").alias("geolocation_state")
)

# Add missing customer and seller zip codes

# Misiing customer zip codes
missing_customer_zips = (
    customers.select('customer_zip_code_prefix')
    .join(
        geolocation.select('geolocation_zip_code_prefix'),
        customers['customer_zip_code_prefix'] == geolocation['geolocation_zip_code_prefix'],
        how = 'left_anti'
    )
)

# Missing seller zip codes
missing_seller_zips = (
    sellers.select('seller_zip_code_prefix')
    .join(
        geolocation.select('geolocation_zip_code_prefix'),
        sellers['seller_zip_code_prefix'] == geolocation['geolocation_zip_code_prefix'],
        how = 'left_anti'
    )
)

# Missing zips
missing_zips = missing_customer_zips.union(missing_seller_zips).dropDuplicates()

# Missing geolocations table

missing_geolocations = missing_zips.select(
    F.col("customer_zip_code_prefix").alias('geolocation_zip_code_prefix'),
    F.lit(None).cast(DoubleType()).alias('geolocation_lat'),
    F.lit(None).cast(DoubleType()).alias('geolocation_lng'),
    F.lit(None).cast(StringType()).alias('geolocation_city'),
    F.lit(None).cast(StringType()).alias('geolocation_state')
)

# Add geolocation city and state data from customers and sellers tables

missing_geolocations = missing_geolocations.join(
    customers.select('customer_zip_code_prefix', 'customer_city', 'customer_state'),
    customers['customer_zip_code_prefix'] == missing_geolocations['geolocation_zip_code_prefix'],
    how = 'left'
).select(
    F.col('geolocation_zip_code_prefix'),
    F.col('geolocation_lat'),
    F.col('geolocation_lng'),
    F.coalesce(F.col('geolocation_city'), F.col('customer_city')).alias('geolocation_city'),
    F.coalesce(F.col('geolocation_state'), F.col('customer_state')).alias('geolocation_state')
).dropDuplicates()

missing_geolocations = missing_geolocations.join(
    sellers.select('seller_zip_code_prefix', 'seller_city', 'seller_state'),
    sellers['seller_zip_code_prefix'] == missing_geolocations['geolocation_zip_code_prefix'],
    how = 'left'
).select(
    F.col('geolocation_zip_code_prefix'),
    F.col('geolocation_lat'),
    F.col('geolocation_lng'),
    F.coalesce(F.col('geolocation_city'), F.col('seller_city')).alias('geolocation_city'),
    F.coalesce(F.col('geolocation_state'), F.col('seller_state')).alias('geolocation_state')
).dropDuplicates()

# Combine with geolocation table

geolocation = geolocation.unionByName(missing_geolocations)

# Star schema

dim_customers = customers
dim_sellers = sellers
dim_products = products
dim_geolocation = geolocation
fact_orders = orders
fact_order_items = order_items
fact_payments = order_payments
fact_reviews = order_reviews


# Data validation

tables = {"dim_customers" : dim_customers, "dim_sellers" : dim_sellers,
          "dim_products" : dim_products, "dim_geolocation" : dim_geolocation, 
          "fact_orders" : fact_orders, "fact_payments" : fact_payments,
          "fact_order_items" : fact_order_items, "fact_reviews" : fact_reviews}

# Primary key checks

def assert_primary_keys(tables) -> None:
    """Validate primary key uniqueness and non-nullness."""
    checks = {
        "dim_customers": ["customer_id"],
        "dim_sellers": ["seller_id"],
        "dim_products": ["product_id"],
        "dim_geolocation": ["geolocation_zip_code_prefix"],
        "fact_orders": ["order_id"],
        "fact_order_items": ["order_id", "order_item_id"],
        "fact_payments": ["order_id", "payment_sequential"],
        "fact_reviews": ["review_id", "order_id"],
    }


    for table_name, pk_cols in checks.items():
        df = tables[table_name]

        condition = reduce(
            or_,
            [F.col(c).isNull() for c in pk_cols]
        )

        has_duplicates = (
            df.groupBy(*pk_cols)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count() > 0
        )

        if bool(df.filter(condition).count()):
            raise ValueError(f"{table_name}: Null values found in primary key columns {pk_cols}")


        if has_duplicates :
            raise ValueError(
                f"{table_name}: duplicate primary key values found for {pk_cols}"
            )
        
# Foreign key checks

def assert_foreign_keys(tables) -> None:
    """Validate foreign key coverage between fact and dimension tables."""

    fk_checks = [
        (
            "fact_orders.customer_id",
            tables["fact_orders"].select("customer_id"),
            "dim_customers.customer_id",
            tables["dim_customers"].select("customer_id"),
            "customer_id",
            "customer_id"
        ),
        (
            "dim_customers.customer_zip_code_prefix",
            tables["dim_customers"].select("customer_zip_code_prefix"),
            "dim_geolocation.geolocation_zip_code_prefix",
            tables["dim_geolocation"].select("geolocation_zip_code_prefix"),
            "customer_zip_code_prefix",
            "geolocation_zip_code_prefix"
        ),
        (
            "dim_sellers.seller_zip_code_prefix",
            tables["dim_sellers"].select("seller_zip_code_prefix"),
            "dim_geolocation.geolocation_zip_code_prefix",
            tables["dim_geolocation"].select("geolocation_zip_code_prefix"),
            "seller_zip_code_prefix",
            "geolocation_zip_code_prefix"
        ),
        (
            "fact_order_items.order_id",
            tables["fact_order_items"].select("order_id"),
            "fact_orders.order_id",
            tables["fact_orders"].select("order_id"),
            "order_id",
            "order_id"
        ),
        (
            "fact_order_items.product_id",
            tables["fact_order_items"].select("product_id"),
            "dim_products.product_id",
            tables["dim_products"].select("product_id"),
            "product_id",
            "product_id"
        ),
        (
            "fact_order_items.seller_id",
            tables["fact_order_items"].select("seller_id"),
            "dim_sellers.seller_id",
            tables["dim_sellers"].select("seller_id"),
            "seller_id",
            "seller_id"
        ),
        (
            "fact_payments.order_id",
            tables["fact_payments"].select("order_id"),
            "fact_orders.order_id",
            tables["fact_orders"].select("order_id"),
            "order_id",
            "order_id"
        ),
        (
            "fact_reviews.order_id",
            tables["fact_reviews"].select("order_id"),
            "fact_orders.order_id",
            tables["fact_orders"].select("order_id"),
            "order_id",
            "order_id"
        ),
    ]

    for child_name, child_df, parent_name, parent_df, child_key, parent_key in fk_checks:

        child_values = (
            child_df
            .select(F.col(child_key).alias("key"))
            .dropna()
            .distinct()
        )

        parent_values = (
            parent_df
            .select(F.col(parent_key).alias("key"))
            .dropna()
            .distinct()
        )

        missing = child_values.join(
            parent_values,
            on="key",
            how="left_anti"
        )

        missing_count = missing.count()

        if missing_count > 0:
            sample = [row["key"] for row in missing.limit(10).collect()]

            raise ValueError(
                f"Foreign key violation: {child_name} contains values not found in {parent_name}. "
                f"Missing count: {missing_count}. Sample: {sample}"
            )
        
# Business rules checks

def assert_business_rules(tables) -> None:
    """Validate important business and data quality rules."""

    fact_orders = tables["fact_orders"]
    fact_order_items = tables["fact_order_items"]
    fact_payments = tables["fact_payments"]
    fact_reviews = tables["fact_reviews"]

    # Numeric fields should not be negative
    numeric_non_negative_checks = [
        ("fact_order_items.price", fact_order_items, "price"),
        ("fact_order_items.freight_value", fact_order_items, "freight_value"),
        ("fact_payments.payment_value", fact_payments, "payment_value"),
        ("fact_payments.payment_installments", fact_payments, "payment_installments"),
    ]

    for field_name, df, col_name in numeric_non_negative_checks:
        invalid_count = (
            df
            .filter(F.col(col_name) < 0)
            .count()
        )

        if invalid_count > 0:
            raise ValueError(
                f"{field_name}: found {invalid_count} negative values"
            )

    # Review scores should be between 1 and 5
    invalid_reviews = (
        fact_reviews
        .filter(
            F.col("review_score").isNull() |
            ~F.col("review_score").between(1, 5)
        )
        .count()
    )

    if invalid_reviews > 0:
        raise ValueError(
            f"fact_reviews.review_score: found {invalid_reviews} invalid scores"
        )

    # Required order fields
    required_order_cols = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp"
    ]

    missing_required_row = (
        fact_orders
        .select([
            F.sum(
                F.when(F.col(c).isNull(), 1).otherwise(0)
            ).alias(c)
            for c in required_order_cols
        ])
        .collect()[0]
        .asDict()
    )

    missing_required = {
        col_name: missing_count
        for col_name, missing_count in missing_required_row.items()
        if missing_count > 0
    }

    if missing_required:
        raise ValueError(
            f"fact_orders: missing required values:\n{missing_required}"
        )
    
# Initiate

def validate_all() -> None:
    """Run all validation checks."""
    
    assert_primary_keys(tables)
    assert_foreign_keys(tables)
    assert_business_rules(tables)

    print("All transformed data validation checks passed successfully.")

validate_all()

# Write parquet files 

def write_parquet(df, table_name, partition_cols=None):
    output_path = f"{CURATED_PATH}/{table_name}/"

    writer = (
        df.write
        .mode("overwrite")
        .format("parquet")
    )

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(output_path)


write_parquet(dim_customers, "dim_customers")
write_parquet(dim_sellers, "dim_sellers")
write_parquet(dim_products, "dim_products")
write_parquet(dim_geolocation, "dim_geolocation")

fact_orders_to_write = (
    fact_orders
    .withColumn("order_year", F.year("order_purchase_timestamp"))
    .withColumn("order_month", F.month("order_purchase_timestamp"))
)

write_parquet(
    fact_orders_to_write,
    "fact_orders",
    partition_cols=["order_year", "order_month"],
)

write_parquet(fact_order_items, "fact_order_items")
write_parquet(fact_payments, "fact_payments")
write_parquet(fact_reviews, "fact_reviews")

job.commit()