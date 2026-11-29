"""Homework 3 (goit-de-hw-03): purchase analysis in PySpark.

Run from the homework folder:

    python solution/main.py                      # generated sample data
    python solution/main.py --data-dir data/real # the real course files

The input directory can also be set with the HW03_DATA_DIR environment
variable. Each step prints its DataFrame with show() and saves the same text
to <output-dir>/pN_*.txt.
"""

import argparse
import contextlib
import io
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))

import analysis  # noqa: E402

DEFAULT_DATA_DIR = "data/sample_generated"
DEFAULT_OUTPUT_DIR = "output"
SHOW_ROWS = 20


def captured(print_something) -> str:
    """Run a function that prints (df.show, df.printSchema) and return its text."""
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        print_something()
    return buffer.getvalue()


def render(df: DataFrame, rows: int = SHOW_ROWS) -> str:
    """The text that df.show(rows, truncate=False) prints."""
    return captured(lambda: df.show(rows, truncate=False))


def report(step: str, title: str, text: str, source: Path, output_dir: Path) -> None:
    """Print one step's output and save it as <output_dir>/<step>.txt."""
    print(f"\n===== {title} =====")
    print(text)
    (output_dir / f"{step}.txt").write_text(
        f"{title}\nInput: {source}\n\n{text}", encoding="utf-8"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--data-dir",
        default=os.environ.get("HW03_DATA_DIR", DEFAULT_DATA_DIR),
        help="folder with users.csv, purchases.csv, products.csv "
        f"(default: $HW03_DATA_DIR or {DEFAULT_DATA_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        default=os.environ.get("HW03_OUTPUT_DIR", DEFAULT_OUTPUT_DIR),
        help=f"folder for the saved show() text (default: {DEFAULT_OUTPUT_DIR})",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    data_dir = Path(args.data_dir)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    names = {
        "users": analysis.USERS_FILE,
        "purchases": analysis.PURCHASES_FILE,
        "products": analysis.PRODUCTS_FILE,
    }
    missing = [f for f in names.values() if not (data_dir / f).is_file()]
    if missing:
        sys.exit(f"Missing in {data_dir}: {', '.join(missing)}")

    spark = (
        SparkSession.builder.appName("goit-de-hw-03")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")  # small data, fewer tasks
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}, input: {data_dir}")

    # Step 1: read each CSV file as a DataFrame
    raw = {name: analysis.read_csv(spark, str(data_dir / f)) for name, f in names.items()}
    text = "\n".join(
        f"{name}: {df.count()} rows\n{captured(df.printSchema)}{render(df, 10)}"
        for name, df in raw.items()
    )
    report("p1_loaded_dataframes", "Step 1. Loaded DataFrames (first 10 rows)", text, data_dir, output_dir)

    # Step 2: drop rows with missing values
    clean = {name: analysis.drop_incomplete_rows(df) for name, df in raw.items()}
    text = "\n".join(
        f"{name}: {raw[name].count()} rows -> {df.count()} rows after dropna()\n"
        f"{render(df, 10)}"
        for name, df in clean.items()
    )
    report("p2_cleaned_dataframes", "Step 2. After removing rows with missing values (first 10 rows)", text, data_dir, output_dir)

    # Shared by steps 3-6, so it is computed once and kept in memory
    enriched = analysis.purchases_with_amount(
        clean["purchases"], clean["products"], clean["users"]
    ).cache()

    # Step 3: total purchase amount per category
    report(
        "p3_total_by_category",
        "Step 3. Total purchase amount per category",
        render(analysis.total_by_category(enriched)),
        data_dir,
        output_dir,
    )

    # Step 4: the same for users aged 18-25 inclusive
    report(
        "p4_total_by_category_age_18_25",
        "Step 4. Total purchase amount per category, age 18-25 inclusive",
        render(analysis.total_by_category_for_age_group(enriched)),
        data_dir,
        output_dir,
    )

    # Step 5: each category's share of the 18-25 spend, in percent
    shares = analysis.share_by_category_for_age_group(enriched)
    report(
        "p5_share_by_category_age_18_25",
        "Step 5. Share of each category in the total spend of age 18-25, %",
        render(shares),
        data_dir,
        output_dir,
    )

    # Step 6: top 3 categories by that share
    report(
        "p6_top3_categories_age_18_25",
        "Step 6. Top 3 categories by share of spend, age 18-25",
        render(analysis.top_categories_for_age_group(shares)),
        data_dir,
        output_dir,
    )

    spark.stop()


if __name__ == "__main__":
    main()
