from transform import (read_csv, ORDERS, ORDER_ITEMS,
                       build_dim_customer, build_dim_product, build_dim_seller,
                       build_dim_date, build_fact_sales)
from spark_session import SparkManager

WAREHOUSE = "warehouse"  # output folder, created automatically


def write_table(df, name):
    # "overwrite" replaces the old version, so re-running is always safe
    df.write.mode("overwrite").parquet(f"{WAREHOUSE}/{name}")
    print("Saved", name)


with SparkManager("load") as spark:
    orders = read_csv(spark, "olist_orders_dataset.csv", ORDERS)
    items = read_csv(spark, "olist_order_items_dataset.csv", ORDER_ITEMS)

    # .cache() keeps each dimension in memory after it's built once,
    # because we use it twice: to save it, and to look up keys for the facts
    dim_customer = build_dim_customer(spark).cache()
    dim_product = build_dim_product(spark).cache()
    dim_seller = build_dim_seller(spark).cache()
    dim_date = build_dim_date(spark, orders)
    fact_sales = build_fact_sales(items, orders, dim_customer, dim_product, dim_seller)

    tables = {
        "dim_customer": dim_customer,
        "dim_product": dim_product,
        "dim_seller": dim_seller,
        "dim_date": dim_date,
        "fact_sales": fact_sales,
    }
    for name, df in tables.items():
        write_table(df, name)

    # Check: read each table back from disk and count it
    print("\nRow counts read back from disk:")
    for name in tables:
        print(name, spark.read.parquet(f"{WAREHOUSE}/{name}").count())