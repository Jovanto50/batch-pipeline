# Batch Pipeline

A learning project: a **batch ETL pipeline in PySpark** that reads raw CSV files,
cleans them, and loads them into a **star schema** (fact + dimension tables).

I'm a software engineer moving into data engineering, and this repo tracks my
progress step by step.

## Dataset

[Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
from Kaggle (9 CSV files, about 126 MB).

The CSVs are **not** stored in this repo (they are too big for git, and data
doesn't belong in source control). To run the project, download them from Kaggle
and put them in a folder called `RawData/` in the project root. `.gitignore`
already excludes that folder.

## Tech stack

- Python 3.11 (conda env `spark`)
- PySpark
- OpenJDK 17
- Windows + Anaconda Prompt

## Project layout

| Path | What it is |
| --- | --- |
| `hello_spark.py` | Smoke test that Spark starts and runs |
| `spark_session.py` | Shared helper (`SparkManager`) that builds a SparkSession with the Windows fixes |
| `RawData/` | Raw Olist CSVs (local only, ignored by git) |

## Roadmap / learning log

- [x] **Step 1: Setup** — conda env, Java, PySpark, first SparkSession
- [x] **Step 2: Dataset** — downloaded the Olist CSVs into `RawData/`
- [ ] **Step 3: Explore (Extract)** — read the CSVs with Spark, inspect schemas and data quality
- [ ] **Step 4: Schema design** — design the star schema (facts and dimensions)
- [ ] **Step 5: Transform** — clean and reshape the data
- [ ] **Step 6: Load** — write the star schema tables (Parquet)
- [ ] **Step 7: Query** — answer business questions with Spark SQL

## Notes to self

- My Windows hostname has an underscore, so every SparkSession needs
  `spark.driver.host=localhost` and `spark.driver.bindAddress=127.0.0.1`.
- Set `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` to `sys.executable` so Spark
  uses the conda Python, not the Windows Store alias.
