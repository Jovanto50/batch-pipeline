# Batch Pipeline

A **batch ETL pipeline in PySpark** that reads raw e-commerce CSV files, cleans
them, and loads them into a **star schema** (one fact table plus four dimension
tables) saved as Parquet. The finished warehouse is then queried with Spark SQL.

I built this as a hands-on project while moving from software engineering into
data engineering.

---

## What the pipeline does

```
RawData/*.csv  ──►  Extract  ──►  Transform  ──►  Load  ──►  warehouse/*.parquet  ──►  Spark SQL
 (9 Olist CSVs)     read with      clean, dedupe,    write       (star schema)            queries
                    explicit       build dims,       Parquet
                    schemas        surrogate keys,
                                   fact table
```

| Stage | Script | What happens |
| --- | --- | --- |
| Setup | `spark_session.py` | `SparkManager` class creates one SparkSession with the Windows fixes |
| Extract (explore) | `explore.py` | Reads each CSV and prints row counts, schemas, sample rows, nulls per column |
| Transform | `transform.py` | Explicit schemas, cleaning, dimension tables, date dimension, fact table |
| Load | `load.py` | Builds every table and writes it to `warehouse/` as Parquet, then reads each back to check counts |
| Query | `query.py` | Registers the Parquet tables as SQL views and answers business questions |

---

## Dataset

[Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
from Kaggle: about 100k real orders from 2016 to 2018, split across 9 CSV files
(about 126 MB).

Files used: orders, order items, customers, products, sellers, and the product
category translation file.

The CSVs are **not** stored in this repo. Data is large, changes every run, and
can always be downloaded again or rebuilt by the pipeline, so only code goes in
git. See `.gitignore`.

---

## Star schema

**Grain:** one row in `fact_sales` = one item sold in one order (one row of
`olist_order_items_dataset.csv`). This is the most detailed level, so it can
always be summed up but never needs to be split apart.

```
                 dim_date
                    │
dim_customer ── fact_sales ── dim_product
                    │
                dim_seller
```

| Table | Rows | Columns |
| --- | ---: | --- |
| `fact_sales` | 112,650 | `date_key`, `customer_key`, `product_key`, `seller_key`, `order_id`, `order_item_id`, `order_status`, `price`, `freight_value`, `total_value` |
| `dim_customer` | 99,442 | `customer_key`, `customer_id`, `customer_unique_id`, `zip_prefix`, `city`, `state` |
| `dim_product` | 32,952 | `product_key`, `product_id`, `category` (English), photos, weight and size columns |
| `dim_seller` | 3,096 | `seller_key`, `seller_id`, `zip_prefix`, `city`, `state` |
| `dim_date` | 775 | `date_key` (yyyymmdd), `date`, `year`, `quarter`, `month`, `month_name`, `day_name`, `is_weekend` |

Each dimension includes one extra **Unknown** row (key `-1`).

### Design choices

- **Surrogate keys.** Each dimension gets a simple integer key instead of the
  long text IDs. Smaller, faster joins, and it allows an Unknown row.
- **Unknown rows (`-1`).** Fact rows with no matching dimension point to `-1`
  instead of being dropped or left empty, so no sale is ever lost.
- **Degenerate dimension.** `order_id` stays in the fact table without its own
  dimension, so items can still be grouped by order.
- **Generated date dimension.** One row for every day between the first and
  last purchase, including days with no sales.
- **`customer_id` vs `customer_unique_id`.** Olist creates a new `customer_id`
  for every order. `customer_unique_id` identifies the actual person, so it is
  kept as an attribute for repeat-customer analysis.

---

## Data quality handling

Findings from the explore step and how the pipeline handles them:

| Issue | Fix |
| --- | --- |
| `inferSchema` read zip codes as integers and dropped leading zeros (`01151` → `1151`) | Explicit schemas read zip codes as strings, then `lpad` to 5 digits |
| Source columns misspelled `product_name_lenght` / `product_description_lenght` | Renamed through the explicit schema |
| 610 products with no category | Left join to the translation file, then `coalesce` to English name, Portuguese name, or `unknown` |
| Category names in Portuguese | Translated with `product_category_name_translation.csv` |
| Inconsistent city and state text | `trim`, `initcap` for cities, `upper` for states |
| 2,965 orders with no delivery date | Kept: these are mostly canceled or undelivered orders, so the null is meaningful |
| Possible duplicate IDs | `dropDuplicates` on each dimension's natural key, checked with rows = distinct keys |

### Validation checks

- Every dimension: row count equals distinct key count (no duplicates).
- `fact_sales` row count equals the `order_items` source count (112,650), so no
  sale is lost or duplicated by the joins.
- Count of fact rows pointing at Unknown (`-1`) keys for each dimension.
- After loading, every table is read back from Parquet and counted.

---

## Example queries

From `query.py`:

1. Top product categories by sales per month in 2018
2. Orders and sales by customer state
3. Weekend vs weekday shopping (items sold and average item value)

Every query follows the star schema pattern: start at `fact_sales`, join the
dimensions you need, group by what you want to slice on.

```sql
SELECT d.month, p.category, ROUND(SUM(f.total_value), 2) AS sales
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
JOIN dim_date d    ON f.date_key = d.date_key
WHERE d.year = 2018
GROUP BY d.month, p.category
ORDER BY d.month, sales DESC
```

---

## Tech stack

- Python 3.11 (conda env `spark`)
- PySpark (Spark SQL and DataFrame API)
- OpenJDK 17
- Parquet for storage
- Windows + Anaconda Prompt, with Hadoop `winutils.exe` and `hadoop.dll`
- Git and GitHub

---

## How to run it

### 1. Environment

```
conda create -n spark -c conda-forge python=3.11 openjdk=17 pyspark
conda activate spark
```

### 2. Windows only: Hadoop helper files

Spark uses Hadoop's file library to write files, which needs two helpers on
Windows.

1. Create `C:\hadoop\bin`.
2. Download `winutils.exe` and `hadoop.dll` from the `hadoop-3.3.6/bin` folder
   of [cdarlint/winutils](https://github.com/cdarlint/winutils) into
   `C:\hadoop\bin`.
3. Copy `hadoop.dll` into `C:\Windows\System32`.
4. Set `HADOOP_HOME` for the conda env:
   ```
   conda env config vars set HADOOP_HOME=C:\hadoop
   conda deactivate
   conda activate spark
   ```

### 3. Data

Download the Olist dataset from Kaggle and unzip the CSVs into `RawData/` in
the project folder.

### 4. Run

From the project folder:

```
python explore.py       # look at the raw data
python transform.py     # build tables in memory and print checks
python load.py          # write the star schema to warehouse/
python query.py         # run the example SQL queries
```

Add `2>nul` to the end of a command to hide Spark's log messages.

---

## Project layout

| Path | What it is | In git? |
| --- | --- | --- |
| `spark_session.py` | `SparkManager` helper class | Yes |
| `explore.py` | Extract and explore the raw CSVs | Yes |
| `transform.py` | Schemas, cleaning, dimension and fact builders | Yes |
| `load.py` | Writes the star schema to Parquet | Yes |
| `query.py` | Spark SQL queries on the warehouse | Yes |
| `RawData/` | Raw Olist CSVs | No |
| `warehouse/` | Output Parquet tables | No |

---

## Concepts learned

- **ETL:** Extract (read raw files), Transform (clean and reshape), Load (save
  the result). Raw files are never modified, so the pipeline can always be
  re-run from scratch.
- **SparkSession:** the entry point to Spark. `local[*]` runs Spark on one
  machine using all CPU cores; the same code scales to a cluster.
- **Lazy evaluation:** transformations only build a plan. Spark does the work
  when an action like `count()`, `show()` or `write` runs.
- **Explicit schemas vs `inferSchema`:** declaring types prevents silent type
  changes such as lost leading zeros.
- **Star schema:** a central fact table of measurable events surrounded by
  dimension tables that describe who, what, where and when.
- **Grain, surrogate keys, Unknown rows, degenerate dimensions.**
- **Joins:** left joins keep every row from the left side; `coalesce` picks the
  first non-null value.
- **Window functions:** `row_number()` creates surrogate keys. Without a
  partition it moves all data to one core, which is fine at this size but not
  at billions of rows.
- **Caching:** `.cache()` keeps a DataFrame in memory when it is used more than
  once.
- **Parquet:** columnar, compressed, and stores the schema with the data. Each
  table is a folder of `part-*.parquet` files plus a `_SUCCESS` marker.
- **Spark and Hadoop:** Spark replaced Hadoop MapReduce for processing but
  still uses Hadoop's file library, which is why Windows needs `winutils.exe`.
- **Spark SQL:** `createOrReplaceTempView` lets SQL query DataFrames directly.

---

## Windows troubleshooting

| Problem | Fix |
| --- | --- |
| `ModuleNotFoundError: No module named 'pyspark'` | The prompt shows `(base)`. Run `conda activate spark` first |
| Hostname with an underscore breaks Spark | `SparkManager` sets `spark.driver.host=localhost` and `spark.driver.bindAddress=127.0.0.1` |
| `Python worker failed to connect back` | `SparkManager` sets `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` |
| `HADOOP_HOME and hadoop.home.dir are unset` | Complete the Hadoop helper file setup above |
| "File in use" or "access denied" while writing | Pause OneDrive syncing, or move the project out of OneDrive |
| `SUCCESS: The process ... has been terminated` at the end of a run | Normal Spark shutdown on Windows, safe to ignore |
| `git push` rejected with "fetch first" | Run `git pull --rebase`, then `git push` |

---

## Next steps

- Orchestrate the pipeline with Apache Airflow
- Pull data from an API instead of static CSVs
- Add payments and reviews to the star schema
- Partition `fact_sales` by year and month
- Add automated tests for the transform functions
