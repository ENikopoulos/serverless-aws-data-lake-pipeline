CREATE OR REPLACE VIEW monthly_revenue AS
SELECT
    DATE_TRUNC('month', fact_orders.order_purchase_timestamp) AS month,
    ROUND(SUM(fact_payments.payment_value), 2) AS revenue,
    COUNT(DISTINCT fact_orders.order_id) AS number_of_orders,
    ROUND((SUM(fact_payments.payment_value) / COUNT(DISTINCT fact_orders.order_id)), 2) AS average_value
FROM
    olist_curated.fact_orders
JOIN
    olist_curated.fact_payments
ON
    fact_orders.order_id = fact_payments.order_id
GROUP BY
    date_trunc('month', fact_orders.order_purchase_timestamp)
ORDER BY
    revenue DESC;


CREATE OR REPLACE VIEW top_product_categories AS
SELECT
    p.product_category_name_english AS product_name,
    ROUND(SUM(oi.price + oi.freight_value), 2) AS revenue,
    COUNT(*) AS products_sold,
    ROUND(CAST(AVG(oi.price) AS DOUBLE) , 2) AS average_price
FROM
    dim_products p
JOIN
    fact_order_items oi
ON
    p.product_id = oi.product_id
GROUP BY
    p.product_category_name_english
ORDER BY
    revenue DESC
LIMIT 10;


CREATE OR REPLACE VIEW repeat_customers AS
WITH customer_total_orders AS 
(
    SELECT 
        customer_unique_id AS customer,
        COUNT(*) AS total_orders,
    CASE
        WHEN COUNT(*) = 1 THEN '1 order'
        WHEN COUNT(*) = 2 THEN '2 orders'
        WHEN COUNT(*)  = 3 THEN '3 orders'
    ELSE
        '4+ orders'
    END AS customer_segment
    FROM 
        fact_orders
    GROUP BY
        customer_unique_id
)

SELECT 
    customer_segment,
    COUNT(*) AS number_of_customers,
    ROUND(CAST(COUNT(*) AS DOUBLE) / SUM(COUNT(*)) OVER(), 3) AS percentage_of_customers
FROM 
    customer_total_orders
GROUP BY 
    customer_segment
ORDER BY
    number_of_customers DESC;\


CREATE OR REPLACE VIEW review_score AS
SELECT
    COUNT(*) AS number_of_reviews,
    CASE
        WHEN review_score = 1 THEN '1 Star'
        WHEN review_score = 2 THEN '2 Stars'
        WHEN review_score = 3 THEN '3 Stars'
        WHEN review_score = 4 THEN '4 Stars'
        ELSE
            '5 Stars'
    END AS star_rating,
    ROUND(CAST(COUNT(*) AS DOUBLE) / SUM(COUNT(*)) OVER(),3) AS review_percentage
FROM
    fact_reviews
GROUP BY
    review_score
ORDER BY
    star_rating DESC;


CREATE OR REPLACE VIEW top_sellers_reveue AS
WITH sellers_revenue AS (
    SELECT
        s.seller_id,
        s.seller_state AS state,
        COUNT(*) AS items_sold,
        ROUND(AVG(oi.price + oi.freight_value),2) AS average_item_price,
        ROUND(SUM(oi.freight_value + oi.price),2) AS seller_revenue
    FROM
        dim_sellers s
    INNER JOIN
        fact_order_items oi
    ON
        s.seller_id = oi.seller_id
    GROUP BY
        s.seller_id,
        s.seller_state
)

SELECT
    *,
    DENSE_RANK() OVER(ORDER BY seller_revenue DESC) AS rank
FROM
    sellers_revenue
ORDER BY
    rank;


CREATE OR REPLACE VIEW order_delivery_classification AS
WITH orders_classified AS (
    SELECT
        CASE
            WHEN order_delivered_customer_date > order_estimated_delivery_date THEN 'Late Delivery'
            WHEN order_delivered_customer_date < order_estimated_delivery_date THEN 'Early Delivery'
            ELSE 'On-time'
        END AS delivery_classification
    FROM
        fact_orders
    WHERE
        order_status = 'delivered'
)

SELECT
    *,
    COUNT(*) AS orders_count,
    ROUND(CAST(COUNT(*) AS DOUBLE) / SUM(COUNT(*)) OVER(), 3) AS orders_percentage
FROM
    orders_classified
GROUP BY
    delivery_classification;


CREATE OR REPLACE VIEW geolocation_seller_revenue AS
SELECT
    a.seller_id,
    a.seller_zip_code_prefix AS zip_code,
    b.geolocation_lat AS latitude,
    b.geolocation_lng AS longitude,
    a.seller_city AS city,
    a.seller_state AS state,
    ROUND(CAST(SUM(c.price + c.freight_value) AS DOUBLE), 2) AS revenue
FROM
    dim_sellers a
INNER JOIN
    dim_geolocation b
    ON a.seller_zip_code_prefix = b.geolocation_zip_code_prefix
INNER JOIN
    fact_order_items c
    ON c.seller_id = a.seller_id
GROUP BY
    a.seller_id, 
    seller_zip_code_prefix, 
    geolocation_lat, 
    geolocation_lng, 
    seller_city, 
    seller_state
ORDER BY
    revenue DESC;