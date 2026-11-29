"""Transformations for homework 3 (goit-de-hw-03).

Every function takes DataFrames and returns a DataFrame. Nothing here triggers
a Spark job: the caller decides when to run an action (show, collect, write).
That keeps the logic testable on tiny in-memory DataFrames.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

USERS_FILE = "users.csv"
PURCHASES_FILE = "purchases.csv"
PRODUCTS_FILE = "products.csv"

AGE_MIN = 18
AGE_MAX = 25
TOP_N = 3


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    """Step 1. Read one CSV file with a header row.

    inferSchema costs one extra pass over the file. It is used here on purpose:
    the files are small and the assignment does not fix the column types, so the
    types are taken from the data and printed for inspection. A production job
    would pass an explicit schema instead (see homework/README.md).
    """
    return spark.read.csv(path, header=True, inferSchema=True)


def drop_incomplete_rows(df: DataFrame) -> DataFrame:
    """Step 2. Remove every row that has a missing value in any column."""
    return df.dropna(how="any")


def purchases_with_amount(
    purchases: DataFrame, products: DataFrame, users: DataFrame
) -> DataFrame:
    """One row per purchase with its category, the buyer's age and the amount.

    amount = quantity * price. Inner joins: a purchase whose user or product
    was removed during cleaning (or never existed) cannot be attributed and is
    left out.
    """
    return (
        purchases.join(products, on="product_id", how="inner")
        .join(users, on="user_id", how="inner")
        .withColumn("amount", F.col("quantity") * F.col("price"))
        .select("purchase_id", "user_id", "age", "category", "amount")
    )


def total_by_category(enriched: DataFrame) -> DataFrame:
    """Step 3. Total purchase amount per product category."""
    return (
        enriched.groupBy("category")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount"))
        .orderBy(F.col("total_amount").desc(), "category")
    )


def only_age_group(
    enriched: DataFrame, age_min: int = AGE_MIN, age_max: int = AGE_MAX
) -> DataFrame:
    """Purchases made by users aged age_min..age_max, both bounds included."""
    return enriched.filter(F.col("age").between(age_min, age_max))


def total_by_category_for_age_group(
    enriched: DataFrame, age_min: int = AGE_MIN, age_max: int = AGE_MAX
) -> DataFrame:
    """Step 4. Total purchase amount per category for the age group."""
    return (
        only_age_group(enriched, age_min, age_max)
        .groupBy("category")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount_18_25"))
        .orderBy(F.col("total_amount_18_25").desc(), "category")
    )


def share_by_category_for_age_group(
    enriched: DataFrame, age_min: int = AGE_MIN, age_max: int = AGE_MAX
) -> DataFrame:
    """Step 5. Each category's share of everything the age group spent.

    percentage = category amount / amount of the whole age group * 100,
    rounded to 2 decimals. The share is computed from unrounded sums, so the
    only rounding error is the final one.
    """
    per_category = (
        only_age_group(enriched, age_min, age_max)
        .groupBy("category")
        .agg(F.sum("amount").alias("amount"))
    )
    grand_total = per_category.agg(F.sum("amount").alias("grand_total"))

    return (
        per_category.crossJoin(grand_total)  # grand_total is exactly one row
        .select(
            "category",
            F.round("amount", 2).alias("total_amount_18_25"),
            F.round(F.col("amount") / F.col("grand_total") * 100, 2).alias(
                "percentage_18_25"
            ),
        )
        .orderBy(F.col("percentage_18_25").desc(), "category")
    )


def top_categories_for_age_group(shares: DataFrame, n: int = TOP_N) -> DataFrame:
    """Step 6. The n categories with the highest share (ties: by name)."""
    return shares.orderBy(F.col("percentage_18_25").desc(), "category").limit(n)
