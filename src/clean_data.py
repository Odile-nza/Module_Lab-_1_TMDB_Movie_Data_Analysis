# ============================================================
# Step 2: Data Cleaning & Transformation (PySpark)
# ============================================================
# Loads raw movie data, cleans and transforms it into a
# structured Spark DataFrame ready for analysis.
# ============================================================

import json
import logging
import numpy as np
import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType
)

from config import (
    RAW_DATA_PATH,
    PROCESSED_DATA_PATH,
    MIN_BUDGET_FOR_ROI
)

logger = logging.getLogger(__name__)

# Columns to drop — no analytical value
COLUMNS_TO_DROP = [
    'adult', 'imdb_id', 'original_title',
    'video', 'homepage', 'backdrop_path',
    'origin_country'
]

# Placeholder text values to replace with null
PLACEHOLDERS = ['No Data', 'N/A', 'NA', 'none', 'None', '-', '']

# Final column order matching lab specification
FINAL_COLUMNS = [
    'id', 'title', 'tagline', 'release_date', 'genres',
    'belongs_to_collection', 'original_language', 'budget_musd',
    'revenue_musd', 'production_companies', 'production_countries',
    'vote_count', 'vote_average', 'popularity', 'runtime',
    'overview', 'spoken_languages', 'poster_path',
    'cast', 'cast_size', 'director', 'crew_size'
]


# ============================================================
# STEP 1 — DROP IRRELEVANT COLUMNS
# ============================================================

def drop_irrelevant_columns(df: DataFrame) -> DataFrame:
    """
    Drops columns that have no analytical value.

    PySpark note: drop() accepts a list and silently ignores
    column names that don't exist — no need to filter first.

    Args:
        df (DataFrame): Raw Spark DataFrame.

    Returns:
        DataFrame: DataFrame with irrelevant columns removed.
    """
    existing = [c for c in COLUMNS_TO_DROP if c in df.columns]
    df = df.drop(*existing)
    logger.info(
        f"Dropped {len(existing)} columns. "
        f"Remaining: {len(df.columns)}"
    )
    return df


# ============================================================
# STEP 2 — EXTRACT JSON-LIKE COLUMNS WITH UDFs
# ============================================================

# Why UDFs for JSON extraction:
# PySpark has no ast.literal_eval equivalent.
# These columns were stored as Python repr strings (not valid
# JSON) so we use Python UDFs to parse them safely.
# UDFs run row-by-row in Python — acceptable here because the
# dataset is tiny. For large datasets, use Spark native JSON
# functions (from_json, get_json_object) instead.

@F.udf(returnType=StringType())
def extract_collection_name(value: str):
    """Extracts the collection name from a dict-like string."""
    try:
        parsed = eval(value)  # safe here — TMDB data is trusted
        if isinstance(parsed, dict):
            return parsed.get('name')
    except Exception:
        pass
    return None


@F.udf(returnType=StringType())
def extract_names_pipe(value: str):
    """
    Extracts 'name' fields from a list-of-dicts string,
    joining them with a pipe separator.

    Why pipe: Some company/country names contain commas,
    so comma separation would break downstream splitting.
    """
    try:
        parsed = eval(value)
        if isinstance(parsed, list):
            return '|'.join([item.get('name', '') for item in parsed if item.get('name')])
    except Exception:
        pass
    return None


@F.udf(returnType=StringType())
def extract_english_names_pipe(value: str):
    """
    Extracts 'english_name' fields from spoken_languages.

    Why english_name over name: The 'name' field can be empty
    for some languages (e.g. Xhosa returns an empty string).
    'english_name' is always populated.
    """
    try:
        parsed = eval(value)
        if isinstance(parsed, list):
            names = [
                item.get('english_name', '') or item.get('name', '')
                for item in parsed
            ]
            return '|'.join([n for n in names if n])
    except Exception:
        pass
    return None


def extract_json_columns(df: DataFrame) -> DataFrame:
    """
    Applies UDFs to extract useful values from nested
    JSON-like string columns.

    Args:
        df (DataFrame): Spark DataFrame with raw JSON columns.

    Returns:
        DataFrame: DataFrame with flat extracted string columns.
    """
    if 'belongs_to_collection' in df.columns:
        df = df.withColumn(
            'belongs_to_collection',
            extract_collection_name(F.col('belongs_to_collection'))
        )

    if 'genres' in df.columns:
        df = df.withColumn('genres', extract_names_pipe(F.col('genres')))

    if 'production_companies' in df.columns:
        df = df.withColumn(
            'production_companies',
            extract_names_pipe(F.col('production_companies'))
        )

    if 'production_countries' in df.columns:
        df = df.withColumn(
            'production_countries',
            extract_names_pipe(F.col('production_countries'))
        )

    if 'spoken_languages' in df.columns:
        df = df.withColumn(
            'spoken_languages',
            extract_english_names_pipe(F.col('spoken_languages'))
        )

    logger.info("JSON columns extracted successfully.")
    return df


# ============================================================
# STEP 3 — CAST DATA TYPES
# ============================================================

def convert_data_types(df: DataFrame) -> DataFrame:
    """
    Casts columns to their correct Spark data types.

    PySpark note: cast() with an incompatible value produces
    null rather than raising an error — equivalent to
    Pandas errors='coerce'. This makes the pipeline robust
    against unexpected raw values.

    Args:
        df (DataFrame): DataFrame with raw string types.

    Returns:
        DataFrame: DataFrame with proper numeric/date types.
    """
    # Cast numeric columns — invalid strings become null
    numeric_casts = {
        'id':           LongType(),
        'budget':       DoubleType(),
        'revenue':      DoubleType(),
        'runtime':      DoubleType(),
        'vote_count':   LongType(),
        'vote_average': DoubleType(),
        'popularity':   DoubleType(),
    }

    for col_name, dtype in numeric_casts.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(dtype))

    # Parse release_date string to date type
    # Why to_date: Enables year extraction and date filtering
    if 'release_date' in df.columns:
        df = df.withColumn(
            'release_date',
            F.to_date(F.col('release_date'), 'yyyy-MM-dd')
        )

    logger.info("Data types cast successfully.")
    return df


# ============================================================
# STEP 4 — HANDLE MISSING & UNREALISTIC VALUES
# ============================================================

def handle_missing_values(df: DataFrame) -> DataFrame:
    """
    Replaces unrealistic zero values and known placeholders
    with null, then converts budget/revenue to Million USD.

    PySpark pattern: F.when(condition, value).otherwise(null)
    is the Spark equivalent of np.where / pandas .replace().

    Why replace zero budget/revenue with null:
    A $0 figure means the data is missing — not that the
    movie cost nothing. Keeping zeros would make ROI and
    profit calculations meaningless.

    Args:
        df (DataFrame): DataFrame with raw values.

    Returns:
        DataFrame: DataFrame with cleaned values.
    """
    # Replace zero budget and revenue with null
    for col_name in ['budget', 'revenue', 'runtime']:
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.when(F.col(col_name) == 0, None)
                 .otherwise(F.col(col_name))
            )

    # Convert budget and revenue to Million USD
    # Why: $356,000,000 → $356.0M — more readable for analysis
    if 'budget' in df.columns:
        df = df.withColumn('budget_musd', F.col('budget') / 1_000_000)
        df = df.drop('budget')

    if 'revenue' in df.columns:
        df = df.withColumn('revenue_musd', F.col('revenue') / 1_000_000)
        df = df.drop('revenue')

    # Set vote_average to null where vote_count is 0
    # Why: A rating with zero votes is statistically meaningless
    if 'vote_count' in df.columns and 'vote_average' in df.columns:
        df = df.withColumn(
            'vote_average',
            F.when(F.col('vote_count') == 0, None)
             .otherwise(F.col('vote_average'))
        )

    # Replace known placeholder strings with null in text cols
    for col_name in ['overview', 'tagline']:
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.when(F.col(col_name).isin(PLACEHOLDERS), None)
                 .otherwise(F.col(col_name))
            )
            # Also replace empty string with null
            df = df.withColumn(
                col_name,
                F.when(
                    (F.col(col_name).isNotNull()) &
                    (F.trim(F.col(col_name)) == ''),
                    None
                ).otherwise(F.col(col_name))
            )

    logger.info("Missing and unrealistic values handled.")
    return df


# ============================================================
# STEP 5 — REMOVE DUPLICATES
# ============================================================

def remove_duplicates(df: DataFrame) -> DataFrame:
    """
    Removes rows with missing identifiers and exact duplicates.

    PySpark note: dropDuplicates() on a subset is equivalent
    to Pandas drop_duplicates(subset=..., keep='first').

    Args:
        df (DataFrame): Spark DataFrame to deduplicate.

    Returns:
        DataFrame: Deduplicated DataFrame.
    """
    before = df.count()

    # Drop rows where id or title is null
    df = df.filter(
        F.col('id').isNotNull() & F.col('title').isNotNull()
    )

    # Drop rows that are exact duplicates on id + title
    df = df.dropDuplicates(['id', 'title'])

    after = df.count()
    logger.info(
        f"Duplicates removed. "
        f"Before: {before}, after: {after}, "
        f"removed: {before - after}"
    )
    return df


# ============================================================
# STEP 6 — FILTER ROWS
# ============================================================

def filter_rows(df: DataFrame) -> DataFrame:
    """
    Keeps only rows with sufficient data and Released status.

    PySpark approach for minimum non-null count:
    Spark has no direct notna().sum(axis=1). We simulate it by
    summing boolean expressions (1 when not null, 0 when null)
    across every column and filtering on the total.

    Args:
        df (DataFrame): Spark DataFrame to filter.

    Returns:
        DataFrame: Filtered DataFrame.
    """
    before = df.count()

    # Build a column that counts non-null values per row
    # Each F.col(c).isNotNull() evaluates to True/False (1/0)
    non_null_count = sum(
        F.col(c).isNotNull().cast(IntegerType())
        for c in df.columns
    )
    df = df.withColumn('_non_null_count', non_null_count)
    df = df.filter(F.col('_non_null_count') >= 10)
    df = df.drop('_non_null_count')

    # Keep only Released movies then drop status column
    if 'status' in df.columns:
        df = df.filter(F.col('status') == 'Released')
        df = df.drop('status')

    after = df.count()
    logger.info(
        f"Rows filtered. Before: {before}, after: {after}"
    )
    return df


# ============================================================
# STEP 7 — ADD PLACEHOLDER COLUMNS
# ============================================================

def add_placeholder_columns(df: DataFrame) -> DataFrame:
    """
    Adds null placeholder columns for cast and crew data
    which will be populated in the next pipeline step.

    Why add them here: Maintains consistent column structure
    across pipeline steps so downstream code can always
    reference these columns by name.

    Args:
        df (DataFrame): Cleaned Spark DataFrame.

    Returns:
        DataFrame: DataFrame with placeholder columns added.
    """
    for col_name in ['cast', 'director']:
        df = df.withColumn(col_name, F.lit(None).cast(StringType()))
    for col_name in ['cast_size', 'crew_size']:
        df = df.withColumn(col_name, F.lit(None).cast(LongType()))

    logger.info("Placeholder columns added for cast and crew.")
    return df


# ============================================================
# STEP 8 — REORDER COLUMNS
# ============================================================

def reorder_columns(df: DataFrame) -> DataFrame:
    """
    Selects and reorders columns to the final required layout.

    PySpark note: select() with a column list both reorders
    AND selects — any columns not in the list are dropped.
    Missing columns are silently excluded (handled by the
    list comprehension filter).

    Args:
        df (DataFrame): Spark DataFrame to reorder.

    Returns:
        DataFrame: Reordered DataFrame.
    """
    existing = [c for c in FINAL_COLUMNS if c in df.columns]
    df = df.select(existing)
    logger.info(
        f"Columns reordered. "
        f"Final column count: {len(df.columns)}"
    )
    return df


# ============================================================
# MAIN FUNCTION
# ============================================================

def run_clean_data(spark: SparkSession) -> DataFrame:
    """
    Entry point for the data cleaning step.

    Loads raw CSV into a Spark DataFrame and applies all
    cleaning transformations in sequence.
    Called by main.py as Step 2 of the pipeline.

    Args:
        spark (SparkSession): Active Spark session.

    Returns:
        DataFrame: Fully cleaned Spark DataFrame.
    """
    logger.info("Starting data cleaning and transformation...")

    # Load raw CSV — inferSchema reads column types automatically
    # Why header=True: first row of our CSV contains column names
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")   # handles newlines in overview text
        .option("escape", '"')
        .csv(RAW_DATA_PATH)
    )
    logger.info(f"Raw data loaded. Shape: {df.count()} x {len(df.columns)}")

    # Apply cleaning pipeline in sequence.
    # cast/cast_size/director/crew_size already exist in raw
    # data — fetched via append_to_response in fetch_data.py.
    df = drop_irrelevant_columns(df)
    df = extract_json_columns(df)
    df = convert_data_types(df)
    df = handle_missing_values(df)
    df = remove_duplicates(df)
    df = filter_rows(df)
    df = reorder_columns(df)

    # Save via Pandas to bypass Hadoop's Windows file system layer.
    # Spark's df.write.csv() requires winutils + hadoop.dll on Windows.
    # Converting to Pandas first and saving with pandas.to_csv() is
    # simpler, faster, and produces a single clean file — perfectly
    # appropriate for 18 movies.
    df.toPandas().to_csv(PROCESSED_DATA_PATH, index=False)

    logger.info(f"Processed data saved to {PROCESSED_DATA_PATH}")
    logger.info(f"Final shape: {df.count()} rows x {len(df.columns)} cols")

    # Log null counts for QA
    null_counts = {
        c: df.filter(F.col(c).isNull()).count()
        for c in df.columns
    }
    logger.info(f"Null counts per column:\n{null_counts}")

    return df


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )
    from spark_session import get_spark_session, stop_spark_session
    spark = get_spark_session()
    try:
        run_clean_data(spark)
    finally:
        stop_spark_session(spark)