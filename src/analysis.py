# ============================================================
# Step 4: KPI Analysis (PySpark)
# ============================================================
# Calculates key performance indicators and performs
# advanced analysis using Spark DataFrames.
# ============================================================

import logging

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

from config import (
    PROCESSED_DATA_PATH,
    ANALYSIS_DATA_PATH,
    MIN_BUDGET_FOR_ROI,
    MIN_VOTES_FOR_RATING,
    TOP_N_RESULTS
)

logger = logging.getLogger(__name__)


# ============================================================
# STEP 1 — CALCULATE KPI COLUMNS
# ============================================================

def calculate_kpis(df: DataFrame) -> DataFrame:
    """
    Adds derived KPI columns to the Spark DataFrame.

    PySpark pattern: withColumn() adds or replaces a single
    column. F.when/otherwise is the Spark equivalent of
    np.where — it evaluates a condition row-by-row.

    Why ROI only for budget >= MIN_BUDGET_FOR_ROI:
    Very small budgets produce misleadingly extreme ROI values.
    Filtering to >= 10M ensures the metric is meaningful.

    Args:
        df (DataFrame): Enriched Spark DataFrame.

    Returns:
        DataFrame: DataFrame with profit_musd and roi columns.
    """
    # Profit = Revenue - Budget (both already in Million USD)
    df = df.withColumn(
        'profit_musd',
        F.col('revenue_musd') - F.col('budget_musd')
    )

    # ROI = Revenue / Budget — only where budget >= threshold
    # Why null otherwise: avoids skewed ROI for micro-budget films
    df = df.withColumn(
        'roi',
        F.when(
            F.col('budget_musd') >= MIN_BUDGET_FOR_ROI,
            F.col('revenue_musd') / F.col('budget_musd')
        ).otherwise(None)
    )

    logger.info("KPI columns calculated: profit_musd, roi")
    return df


# ============================================================
# STEP 2 — RANK MOVIES UDF (Spark version)
# ============================================================

def rank_movies(
    df: DataFrame,
    column: str,
    ascending: bool = False,
    min_filter: float = None,
    filter_col: str = None,
    top_n: int = None
) -> DataFrame:
    """
    Ranks movies by a specified column with optional filtering.

    Why a reusable function: The same ranking logic is needed
    for 10 different KPIs. A single function eliminates code
    duplication and ensures consistent behavior across all
    metrics — the same DRY principle as your Pandas version,
    now with Spark operations.

    PySpark notes:
    - orderBy() replaces sort_values()
    - F.row_number() over a Window adds a sequential rank
    - filter() with isNotNull() replaces dropna(subset=[col])

    Args:
        df (DataFrame): Spark DataFrame to rank.
        column (str): Column to rank by.
        ascending (bool): False = highest first (default).
        min_filter (float): Minimum value for filter_col.
        filter_col (str): Column to apply filter on.
        top_n (int): Number of top results to return.

    Returns:
        DataFrame: Ranked Spark DataFrame.
    """
    result = df

    # Apply minimum threshold filter if specified
    if min_filter is not None and filter_col is not None:
        result = result.filter(F.col(filter_col) >= min_filter)

    # Drop rows where ranking column is null
    result = result.filter(F.col(column).isNotNull())

    # Sort by specified column
    sort_col = F.col(column).asc() if ascending else F.col(column).desc()
    result = result.orderBy(sort_col)

    # Add rank column using row_number() over an ordered Window
    # Why Window: row_number() requires a Window spec in Spark
    window_spec = Window.orderBy(sort_col)
    result = result.withColumn('rank', F.row_number().over(window_spec))

    # Limit to top N if specified
    if top_n is not None:
        result = result.limit(top_n)

    # Select display columns — include context columns if present
    display_cols = ['rank', 'title', 'director', column]
    context_cols = [
        'budget_musd', 'revenue_musd', 'profit_musd',
        'roi', 'vote_average', 'vote_count', 'popularity'
    ]
    for col in context_cols:
        if col in result.columns and col != column:
            display_cols.append(col)

    display_cols = [c for c in display_cols if c in result.columns]
    return result.select(display_cols)


# ============================================================
# STEP 3 — BEST/WORST PERFORMING MOVIES
# ============================================================

def analyze_movie_performance(df: DataFrame) -> dict:
    """
    Ranks movies across 10 KPI metrics using the rank_movies
    function. Results are logged and returned as a dictionary
    of Spark DataFrames.

    Args:
        df (DataFrame): Spark DataFrame with KPI columns.

    Returns:
        dict: Dictionary of ranking DataFrames keyed by metric.
    """
    rankings = {}

    metrics = [
        ('highest_revenue', 'revenue_musd',  False, None,                None,          TOP_N_RESULTS),
        ('highest_budget',  'budget_musd',   False, None,                None,          TOP_N_RESULTS),
        ('highest_profit',  'profit_musd',   False, None,                None,          TOP_N_RESULTS),
        ('lowest_profit',   'profit_musd',   True,  None,                None,          TOP_N_RESULTS),
        ('highest_roi',     'roi',           False, MIN_BUDGET_FOR_ROI,  'budget_musd', TOP_N_RESULTS),
        ('lowest_roi',      'roi',           True,  MIN_BUDGET_FOR_ROI,  'budget_musd', TOP_N_RESULTS),
        ('most_voted',      'vote_count',    False, None,                None,          TOP_N_RESULTS),
        ('highest_rated',   'vote_average',  False, MIN_VOTES_FOR_RATING,'vote_count',  TOP_N_RESULTS),
        ('lowest_rated',    'vote_average',  True,  MIN_VOTES_FOR_RATING,'vote_count',  TOP_N_RESULTS),
        ('most_popular',    'popularity',    False, None,                None,          TOP_N_RESULTS),
    ]

    for name, col, asc, min_f, f_col, n in metrics:
        result = rank_movies(
            df, column=col, ascending=asc,
            min_filter=min_f, filter_col=f_col, top_n=n
        )
        rankings[name] = result
        logger.info(f"Ranking: {name}")
        result.show(truncate=False)

    return rankings


# ============================================================
# STEP 4 — FRANCHISE VS STANDALONE
# ============================================================

def analyze_franchise_vs_standalone(df: DataFrame) -> DataFrame:
    """
    Compares franchise vs standalone movie performance.

    PySpark note: F.when on a null check is the cleanest way
    to create a categorical column from a nullable string.
    groupBy().agg() works identically to Pandas groupby().agg()
    with named aggregation expressions.

    Why median ROI: ROI has extreme outliers that pull the
    mean. F.percentile_approx(col, 0.5) computes median in
    Spark (exact median requires collecting all data to driver).

    Args:
        df (DataFrame): Spark DataFrame with KPI columns.

    Returns:
        DataFrame: Comparison stats by movie type.
    """
    df = df.withColumn(
        'movie_type',
        F.when(
            F.col('belongs_to_collection').isNotNull(), 'Franchise'
        ).otherwise('Standalone')
    )

    comparison = df.groupBy('movie_type').agg(
        F.count('title').alias('movie_count'),
        F.round(F.mean('revenue_musd'), 2).alias('mean_revenue'),
        F.round(F.percentile_approx('roi', 0.5), 2).alias('median_roi'),
        F.round(F.mean('budget_musd'), 2).alias('mean_budget'),
        F.round(F.mean('popularity'), 2).alias('mean_popularity'),
        F.round(F.mean('vote_average'), 2).alias('mean_rating')
    )

    logger.info("Franchise vs Standalone comparison:")
    comparison.show(truncate=False)
    return comparison


# ============================================================
# STEP 5 — FRANCHISE ANALYSIS
# ============================================================

def analyze_franchises(df: DataFrame) -> DataFrame:
    """
    Identifies the most successful franchises by revenue.

    PySpark note: filter(col.isNotNull()) is the equivalent
    of Pandas df[df['col'].notna()].

    Args:
        df (DataFrame): Spark DataFrame with KPI columns.

    Returns:
        DataFrame: Franchise stats sorted by total revenue.
    """
    franchise_df = df.filter(F.col('belongs_to_collection').isNotNull())

    franchise_stats = franchise_df.groupBy('belongs_to_collection').agg(
        F.count('title').alias('total_movies'),
        F.round(F.sum('budget_musd'), 2).alias('total_budget'),
        F.round(F.mean('budget_musd'), 2).alias('mean_budget'),
        F.round(F.sum('revenue_musd'), 2).alias('total_revenue'),
        F.round(F.mean('revenue_musd'), 2).alias('mean_revenue'),
        F.round(F.mean('vote_average'), 2).alias('mean_rating')
    ).orderBy(F.col('total_revenue').desc())

    logger.info("Franchise analysis:")
    franchise_stats.show(truncate=False)
    return franchise_stats


# ============================================================
# STEP 6 — DIRECTOR ANALYSIS
# ============================================================

def analyze_directors(df: DataFrame) -> DataFrame:
    """
    Identifies the most successful directors by total revenue.

    Args:
        df (DataFrame): Spark DataFrame with KPI columns.

    Returns:
        DataFrame: Director stats sorted by total revenue.
    """
    director_stats = df.groupBy('director').agg(
        F.count('title').alias('total_movies'),
        F.round(F.sum('revenue_musd'), 2).alias('total_revenue'),
        F.round(F.mean('vote_average'), 2).alias('mean_rating')
    ).orderBy(F.col('total_revenue').desc())

    logger.info("Director analysis:")
    director_stats.show(truncate=False)
    return director_stats


# ============================================================
# STEP 7 — SEARCH QUERIES
# ============================================================

def search_movies(
    df: DataFrame,
    cast_member: str = None,
    director_name: str = None,
    genre: str = None,
    sort_by: str = 'vote_average',
    ascending: bool = False
) -> DataFrame:
    """
    Filters movies by cast member, director, and genre.

    PySpark note: F.col.contains() is a simple substring
    match. For case-insensitive matching, use F.lower() on
    both sides. rlike() supports full regex patterns if needed.

    Why na=False equivalent: In Spark, contains() on a null
    column returns null (not True/False). Wrapping in a
    filter() means null rows are excluded automatically —
    same behaviour as Pandas str.contains(na=False).

    Args:
        df (DataFrame): Spark DataFrame to search.
        cast_member (str): Substring to match in cast column.
        director_name (str): Substring to match in director.
        genre (str): Substring to match in genres column.
        sort_by (str): Column to sort results by.
        ascending (bool): Sort order.

    Returns:
        DataFrame: Filtered and sorted results.
    """
    result = df

    if cast_member:
        result = result.filter(
            F.lower(F.col('cast')).contains(cast_member.lower())
        )

    if director_name:
        result = result.filter(
            F.lower(F.col('director')).contains(director_name.lower())
        )

    if genre:
        result = result.filter(
            F.lower(F.col('genres')).contains(genre.lower())
        )

    sort_col = (
        F.col(sort_by).asc() if ascending
        else F.col(sort_by).desc()
    )
    result = result.orderBy(sort_col)

    count = result.count()
    logger.info(
        f"Search found {count} movies "
        f"(cast={cast_member}, director={director_name}, genre={genre})"
    )

    return result.select(
        'title', 'genres', 'cast', 'director', 'vote_average', 'runtime'
    )


# ============================================================
# MAIN FUNCTION
# ============================================================

def run_analysis(spark: SparkSession) -> DataFrame:
    """
    Entry point for the KPI analysis step.

    Loads enriched CSV into Spark, calculates KPIs, runs all
    analyses and saves the result. Called by main.py Step 4.

    Args:
        spark (SparkSession): Active Spark session.

    Returns:
        DataFrame: Spark DataFrame with KPI columns added.
    """
    logger.info("Starting KPI analysis...")

    # Load enriched data — use the same CSV read pattern
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(PROCESSED_DATA_PATH)
    )
    logger.info(f"Processed data loaded: {df.count()} rows")

    # Calculate KPI columns
    df = calculate_kpis(df)

    # Run all analyses
    analyze_movie_performance(df)
    analyze_franchise_vs_standalone(df)
    analyze_franchises(df)
    analyze_directors(df)

    # Search queries
    logger.info("Search 1: Sci-Fi Action movies with Bruce Willis")
    search_movies(df, cast_member='Bruce Willis', genre='Action').show(truncate=False)

    logger.info("Search 2: Uma Thurman + Quentin Tarantino")
    search_movies(
        df,
        cast_member='Uma Thurman',
        director_name='Quentin Tarantino',
        sort_by='runtime',
        ascending=True
    ).show(truncate=False)

    # Save via Pandas to bypass Hadoop's Windows file system layer
    df.toPandas().to_csv(ANALYSIS_DATA_PATH, index=False)
    logger.info(f"Analysis data saved to {ANALYSIS_DATA_PATH}")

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
        run_analysis(spark)
    finally:
        stop_spark_session(spark)