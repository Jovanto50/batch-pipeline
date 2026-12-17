from pyspark.sql import functions as F
from spark_session import SparkManager

RAW = "RawData"  # relative to the project folder

FILES = [
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
]

def read_csv(spark, name):
    return (
        spark.read
        .option("header", True)       # first row = column names
        .option("inferSchema", True)  # let Spark guess types
        .option("multiLine", True)    # some text fields contain line breaks
        .option("escape", '"')
        .csv(f"{RAW}/{name}")
    )

with SparkManager("explore_olist") as spark:
    for name in FILES:
        df = read_csv(spark, name)
        print("\n" + "=" * 60)
        print(name, "| rows:", df.count())
        df.printSchema()
        df.show(3, truncate=False)

        # Count empty (null) values in each column
        nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
        print("Nulls per column:")
        nulls.show(truncate=False)