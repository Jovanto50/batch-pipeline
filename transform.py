from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType, TimestampType)
from spark_session import SparkManager

RAW = "RawData"

# --- 1. Explicit schemas: we decide the types, not Spark ---
CUSTOMERS = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_zip_code_prefix", StringType()),  # string keeps leading zeros
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
])
PRODUCTS = StructType([
    StructField("product_id", StringType()),
    StructField("product_category_name", StringType()),
    StructField("product_name_length", IntegerType()),         # fixes "lenght" typo
    StructField("product_description_length", IntegerType()),  # fixes "lenght" typo
    StructField("product_photos_qty", IntegerType()),
    StructField("product_weight_g", IntegerType()),
    StructField("product_length_cm", IntegerType()),
    StructField("product_height_cm", IntegerType()),
    StructField("product_width_cm", IntegerType()),
])
SELLERS = StructType([
    StructField("seller_id", StringType()),
    StructField("seller_zip_code_prefix", StringType()),
    StructField("seller_city", StringType()),
    StructField("seller_state", StringType()),
])
TRANSLATION = StructType([
    StructField("product_category_name", StringType()),
    StructField("product_category_name_english", StringType()),
])
ORDERS = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_status", StringType()),
    StructField("order_purchase_timestamp", TimestampType()),
    StructField("order_approved_at", TimestampType()),
    StructField("order_delivered_carrier_date", TimestampType()),
    StructField("order_delivered_customer_date", TimestampType()),
    StructField("order_estimated_delivery_date", TimestampType()),
])
ORDER_ITEMS = StructType([
    StructField("order_id", StringType()),
    StructField("order_item_id", IntegerType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("shipping_limit_date", TimestampType()),
    StructField("price", DoubleType()),
    StructField("freight_value", DoubleType()),
])

def read_csv(spark, filename, schema):
    return (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .schema(schema)
        .csv(f"{RAW}/{filename}")
    )


# --- 2. Reusable helpers ---
def add_surrogate_key(df, key_name, order_col):
    """Number the rows 1, 2, 3... to create a simple integer key."""
    return df.withColumn(key_name, F.row_number().over(Window.orderBy(order_col)))


def add_unknown_row(spark, dim, values):
    """Add a key -1 'Unknown' row for facts that have no match."""
    unknown = spark.createDataFrame([tuple(values.values())], list(values.keys()))
    return dim.unionByName(unknown, allowMissingColumns=True)


# --- 3. One function per dimension ---
def build_dim_customer(spark):
    df = (
        read_csv(spark, "olist_customers_dataset.csv", CUSTOMERS)
        .dropDuplicates(["customer_id"])
        .select(
            "customer_id",
            "customer_unique_id",
            F.lpad("customer_zip_code_prefix", 5, "0").alias("zip_prefix"),
            F.initcap(F.trim("customer_city")).alias("city"),
            F.upper(F.trim("customer_state")).alias("state"),
        )
    )
    df = add_surrogate_key(df, "customer_key", "customer_id")
    return add_unknown_row(spark, df, {"customer_key": -1, "customer_id": "UNKNOWN"})


def build_dim_product(spark):
    products = read_csv(spark, "olist_products_dataset.csv", PRODUCTS)
    translation = read_csv(spark, "product_category_name_translation.csv", TRANSLATION)
    df = (
        products.dropDuplicates(["product_id"])
        .join(translation, "product_category_name", "left")
        .select(
            "product_id",
            F.coalesce("product_category_name_english", "product_category_name",
                       F.lit("unknown")).alias("category"),
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
    )
    df = add_surrogate_key(df, "product_key", "product_id")
    return add_unknown_row(spark, df, {"product_key": -1, "product_id": "UNKNOWN",
                                       "category": "unknown"})


def build_dim_seller(spark):
    df = (
        read_csv(spark, "olist_sellers_dataset.csv", SELLERS)
        .dropDuplicates(["seller_id"])
        .select(
            "seller_id",
            F.lpad("seller_zip_code_prefix", 5, "0").alias("zip_prefix"),
            F.initcap(F.trim("seller_city")).alias("city"),
            F.upper(F.trim("seller_state")).alias("state"),
        )
    )
    df = add_surrogate_key(df, "seller_key", "seller_id")
    return add_unknown_row(spark, df, {"seller_key": -1, "seller_id": "UNKNOWN"})

def build_dim_date(spark, orders):
    # Find the first and last purchase dates, then make one row per day between them
    bounds = orders.select(
        F.min(F.to_date("order_purchase_timestamp")).alias("start"),
        F.max(F.to_date("order_purchase_timestamp")).alias("end"),
    )
    df = (
        bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
        .select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),  # 1 = Sunday, 7 = Saturday
        )
    )
    return add_unknown_row(spark, df, {"date_key": -1})


def build_fact_sales(items, orders, dim_customer, dim_product, dim_seller):
    df = (
        items
        # Bring in customer, status and purchase date from orders
        .join(orders.select("order_id", "customer_id", "order_status",
                            "order_purchase_timestamp"), "order_id", "left")
        .withColumn("date_key",
                    F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int"))
        # Swap each long text ID for its small integer key
        .join(dim_customer.select("customer_id", "customer_key"), "customer_id", "left")
        .join(dim_product.select("product_id", "product_key"), "product_id", "left")
        .join(dim_seller.select("seller_id", "seller_key"), "seller_id", "left")
    )
    return df.select(
        # No match? Point to the Unknown row (-1) instead of leaving it empty
        F.coalesce("date_key", F.lit(-1)).alias("date_key"),
        F.coalesce("customer_key", F.lit(-1)).alias("customer_key"),
        F.coalesce("product_key", F.lit(-1)).alias("product_key"),
        F.coalesce("seller_key", F.lit(-1)).alias("seller_key"),
        "order_id",
        "order_item_id",
        "order_status",
        "price",
        "freight_value",
        F.round(F.col("price") + F.col("freight_value"), 2).alias("total_value"),
    )

# --- 4. Run and check ---
if __name__ == "__main__":
    with SparkManager("transform") as spark:
        orders = read_csv(spark, "olist_orders_dataset.csv", ORDERS)
        items = read_csv(spark, "olist_order_items_dataset.csv", ORDER_ITEMS)

        dim_customer = build_dim_customer(spark)
        dim_product = build_dim_product(spark)
        dim_seller = build_dim_seller(spark)
        dim_date = build_dim_date(spark, orders)
        fact_sales = build_fact_sales(items, orders, dim_customer, dim_product, dim_seller)

        print("dim_date | rows:", dim_date.count())
        dim_date.orderBy("date_key").show(5)

        print("fact_sales | rows:", fact_sales.count())
        fact_sales.show(5, truncate=False)

        # Data quality check: how many facts fell back to an Unknown row?
        print("Facts pointing at Unknown rows:")
        fact_sales.select(
            [F.sum((F.col(k) == -1).cast("int")).alias(k)
             for k in ["date_key", "customer_key", "product_key", "seller_key"]]
        ).show()