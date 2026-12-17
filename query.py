from spark_session import SparkManager

WAREHOUSE = "warehouse"
TABLES = ["dim_customer", "dim_product", "dim_seller", "dim_date", "fact_sales"]

with SparkManager("query") as spark:
    # Give each Parquet folder a table name that SQL can use
    for name in TABLES:
        spark.read.parquet(f"{WAREHOUSE}/{name}").createOrReplaceTempView(name)

    print("1. Top categories by sales per month in 2018")
    spark.sql("""
        SELECT d.month, p.category, ROUND(SUM(f.total_value), 2) AS sales
        FROM fact_sales f
        JOIN dim_product p ON f.product_key = p.product_key
        JOIN dim_date d    ON f.date_key = d.date_key
        WHERE d.year = 2018
        GROUP BY d.month, p.category
        ORDER BY d.month, sales DESC
    """).show(10, truncate=False)

    print("2. Sales by customer state")
    spark.sql("""
        SELECT c.state, COUNT(DISTINCT f.order_id) AS orders,
               ROUND(SUM(f.total_value), 2) AS sales
        FROM fact_sales f
        JOIN dim_customer c ON f.customer_key = c.customer_key
        GROUP BY c.state
        ORDER BY sales DESC
    """).show(5)

    print("3. Weekend vs weekday shopping")
    spark.sql("""
        SELECT d.is_weekend, COUNT(*) AS items_sold,
               ROUND(AVG(f.total_value), 2) AS avg_item_value
        FROM fact_sales f
        JOIN dim_date d ON f.date_key = d.date_key
        GROUP BY d.is_weekend
    """).show()