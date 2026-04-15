# ============================================================
# Step 5: Data Visualization (PySpark + Matplotlib)
# ============================================================
# Converts Spark DataFrames to Pandas just before plotting.
# All chart code is unchanged from the Pandas version —
# only the data loading and preparation lines differ.
# ============================================================

import os
import logging
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from config import ANALYSIS_DATA_PATH, OUTPUT_PATH

logger = logging.getLogger(__name__)

plt.style.use('ggplot')


# ============================================================
# HELPER — SAVE CHART
# ============================================================

def save_chart(filename: str) -> None:
    """
    Saves the current matplotlib figure to the outputs folder.

    Args:
        filename (str): Output PNG filename.
    """
    filepath = os.path.join(OUTPUT_PATH, filename)
    plt.tight_layout()
    plt.savefig(filepath, dpi=150, bbox_inches='tight')
    plt.close()
    logger.info(f"Chart saved: {filepath}")


# ============================================================
# VISUALIZATION 1 — REVENUE VS BUDGET TRENDS
# ============================================================

def plot_revenue_vs_budget(spark_df: DataFrame) -> None:
    """
    Plots revenue and budget trend lines by year.

    PySpark → Matplotlib bridge:
    Aggregate in Spark (fast, distributed), then call
    toPandas() on the small result to hand off to Matplotlib.
    Never call toPandas() on the full DataFrame — only on
    aggregated results of a few rows.

    Args:
        spark_df (DataFrame): Full analysis Spark DataFrame.
    """
    # Aggregate in Spark — drop null years first
    yearly_spark = spark_df.filter(
        F.col('release_year').isNotNull()
    ).groupBy('release_year').agg(
        F.round(F.sum('revenue_musd'), 2).alias('total_revenue'),
        F.round(F.sum('budget_musd'), 2).alias('total_budget')
    ).orderBy('release_year')

    # Convert small aggregated result to Pandas for plotting
    yearly = yearly_spark.toPandas()
    yearly = yearly.dropna(subset=['release_year'])
    yearly['release_year'] = yearly['release_year'].astype(int)

    fig, ax = plt.subplots(figsize=(14, 6))

    ax.plot(
        yearly['release_year'], yearly['total_revenue'],
        marker='o', color='steelblue', linewidth=2,
        label='Total Revenue (MUSD)'
    )
    ax.plot(
        yearly['release_year'], yearly['total_budget'],
        marker='s', color='tomato', linewidth=2,
        label='Total Budget (MUSD)'
    )

    # Only annotate years with significant revenue to avoid clutter
    for _, row in yearly.iterrows():
        if row['total_revenue'] and row['total_revenue'] > 500:
            ax.annotate(
                f"${row['total_revenue']:.0f}M",
                (row['release_year'], row['total_revenue']),
                textcoords='offset points',
                xytext=(0, 8), fontsize=7, color='steelblue'
            )

    ax.set_title(
        'Revenue vs Budget Trends Over Time (Million USD)',
        fontsize=14, fontweight='bold', pad=15
    )
    ax.set_xlabel('Release Year', fontsize=12)
    ax.set_ylabel('Amount (Million USD)', fontsize=12)
    ax.legend(fontsize=11)
    plt.xticks(rotation=45)

    save_chart('viz1_revenue_vs_budget.png')


# ============================================================
# VISUALIZATION 2 — ROI DISTRIBUTION BY GENRE
# ============================================================

def plot_roi_by_genre(spark_df: DataFrame) -> None:
    """
    Plots average ROI per genre as a horizontal bar chart.

    Spark explode() approach:
    genres column contains pipe-separated strings like
    "Action|Adventure". We split on "|" with F.split(),
    then explode() creates one row per genre per movie —
    exactly what Pandas .str.split().explode() did.

    Args:
        spark_df (DataFrame): Full analysis Spark DataFrame.
    """
    # Explode genres in Spark before collecting
    genre_spark = (
        spark_df
        .filter(F.col('roi').isNotNull() & F.col('genres').isNotNull())
        .withColumn('genre', F.explode(F.split(F.col('genres'), r'\|')))
        .groupBy('genre')
        .agg(F.round(F.mean('roi'), 2).alias('avg_roi'))
        .orderBy(F.col('avg_roi').desc())
    )

    genre_roi = genre_spark.toPandas()

    fig, ax = plt.subplots(figsize=(12, 6))

    bars = ax.barh(
        genre_roi['genre'],
        genre_roi['avg_roi'],
        color='steelblue',
        edgecolor='black',
        linewidth=0.5
    )

    for bar, val in zip(bars, genre_roi['avg_roi']):
        ax.text(
            bar.get_width() + 0.1,
            bar.get_y() + bar.get_height() / 2,
            f'{val:.2f}x',
            va='center', fontsize=10
        )

    ax.set_title(
        'Average ROI Distribution by Genre',
        fontsize=14, fontweight='bold', pad=15
    )
    ax.set_xlabel('Average ROI (Revenue / Budget)', fontsize=12)
    ax.set_ylabel('Genre', fontsize=12)

    save_chart('viz2_roi_by_genre.png')


# ============================================================
# VISUALIZATION 3 — POPULARITY VS RATING
# ============================================================

def plot_popularity_vs_rating(spark_df: DataFrame) -> None:
    """
    Scatter plot of popularity vs vote_average coloured by
    franchise vs standalone.

    Why toPandas() here on the full result:
    With only 18 movies this is completely safe. The rule
    of thumb is: never toPandas() on millions of rows.

    Args:
        spark_df (DataFrame): Full analysis Spark DataFrame.
    """
    # Add movie_type label before collecting
    labelled = spark_df.withColumn(
        'movie_type',
        F.when(
            F.col('belongs_to_collection').isNotNull(), 'Franchise'
        ).otherwise('Standalone')
    )

    df = labelled.select(
        'title', 'popularity', 'vote_average', 'movie_type'
    ).toPandas()

    colors = df['movie_type'].map(
        {'Franchise': 'royalblue', 'Standalone': 'tomato'}
    )

    fig, ax = plt.subplots(figsize=(12, 7))

    ax.scatter(
        df['popularity'], df['vote_average'],
        c=colors, s=200, alpha=0.8,
        edgecolors='black', linewidth=0.5
    )

    # Only label the top 5 most popular and top 5 highest rated
    # to keep the chart readable with 307 movies
    top_popular = df.nlargest(5, 'popularity')
    top_rated   = df.nlargest(5, 'vote_average')
    to_label    = pd.concat([top_popular, top_rated]).drop_duplicates(subset='title')

    for _, row in to_label.iterrows():
        ax.annotate(
            row['title'],
            (row['popularity'], row['vote_average']),
            fontsize=8, fontweight='bold',
            xytext=(6, 4),
            textcoords='offset points'
        )

    legend_elements = [
        mpatches.Patch(facecolor='royalblue', label='Franchise'),
        mpatches.Patch(facecolor='tomato', label='Standalone')
    ]
    ax.legend(handles=legend_elements, fontsize=10)

    ax.set_title(
        'Popularity vs Rating',
        fontsize=14, fontweight='bold', pad=15
    )
    ax.set_xlabel('Popularity Score', fontsize=12)
    ax.set_ylabel('Vote Average (out of 10)', fontsize=12)

    save_chart('viz3_popularity_vs_rating.png')


# ============================================================
# VISUALIZATION 4 — YEARLY BOX OFFICE TRENDS
# ============================================================

def plot_yearly_trends(spark_df: DataFrame) -> None:
    """
    Dual-axis chart showing financial trends and movie count.

    All heavy aggregation stays in Spark — only the tiny
    yearly summary (one row per year) moves to Pandas.

    Args:
        spark_df (DataFrame): Full analysis Spark DataFrame.
    """
    yearly_spark = spark_df.filter(
        F.col('release_year').isNotNull()
    ).groupBy('release_year').agg(
        F.round(F.sum('revenue_musd'), 2).alias('total_revenue'),
        F.round(F.sum('budget_musd'), 2).alias('total_budget'),
        F.round(F.sum('profit_musd'), 2).alias('total_profit'),
        F.count('title').alias('movie_count')
    ).orderBy('release_year')

    yearly = yearly_spark.toPandas()
    yearly = yearly.dropna(subset=['release_year'])
    yearly['release_year'] = yearly['release_year'].astype(int)

    fig, ax1 = plt.subplots(figsize=(14, 6))

    ax1.plot(
        yearly['release_year'], yearly['total_revenue'],
        marker='o', color='green', linewidth=2, label='Total Revenue'
    )
    ax1.plot(
        yearly['release_year'], yearly['total_budget'],
        marker='s', color='red', linewidth=2, label='Total Budget'
    )
    ax1.plot(
        yearly['release_year'], yearly['total_profit'],
        marker='^', color='blue', linewidth=2, label='Total Profit'
    )

    # Only annotate high-revenue years to avoid clutter
    for _, row in yearly.iterrows():
        if row['total_revenue'] and row['total_revenue'] > 1000:
            ax1.annotate(
                f"${row['total_revenue']:.0f}M",
                (row['release_year'], row['total_revenue']),
                textcoords='offset points',
                xytext=(0, 8), fontsize=7, color='green'
            )

    ax2 = ax1.twinx()
    ax2.bar(
        yearly['release_year'], yearly['movie_count'],
        alpha=0.2, color='gray', label='Movie Count'
    )
    ax2.set_ylabel('Number of Movies', fontsize=11)
    ax2.set_ylim(0, yearly['movie_count'].max() * 5)

    ax1.set_title(
        'Yearly Box Office Trends (Million USD)',
        fontsize=14, fontweight='bold', pad=15
    )
    ax1.set_xlabel('Release Year', fontsize=12)
    ax1.set_ylabel('Amount (Million USD)', fontsize=12)
    ax1.legend(loc='upper left', fontsize=10)
    ax2.legend(loc='upper right', fontsize=10)
    plt.xticks(rotation=45)

    save_chart('viz4_yearly_trends.png')


# ============================================================
# VISUALIZATION 5 — FRANCHISE VS STANDALONE
# ============================================================

def plot_franchise_vs_standalone(spark_df: DataFrame) -> None:
    """
    Grouped bar charts comparing franchise vs standalone
    performance across 5 KPI metrics.

    Args:
        spark_df (DataFrame): Full analysis Spark DataFrame.
    """
    labelled = spark_df.withColumn(
        'movie_type',
        F.when(
            F.col('belongs_to_collection').isNotNull(), 'Franchise'
        ).otherwise('Standalone')
    )

    comparison_spark = labelled.groupBy('movie_type').agg(
        F.round(F.mean('revenue_musd'), 2).alias('mean_revenue'),
        F.round(F.mean('budget_musd'), 2).alias('mean_budget'),
        F.round(F.mean('profit_musd'), 2).alias('mean_profit'),
        F.round(F.mean('popularity'), 2).alias('mean_popularity'),
        F.round(F.mean('vote_average'), 2).alias('mean_rating')
    )

    comparison = comparison_spark.toPandas().set_index('movie_type')

    metrics = [
        ('mean_revenue',    'Mean Revenue\n(MUSD)',  'steelblue'),
        ('mean_budget',     'Mean Budget\n(MUSD)',   'tomato'),
        ('mean_profit',     'Mean Profit\n(MUSD)',   'green'),
        ('mean_popularity', 'Mean Popularity',       'purple'),
        ('mean_rating',     'Mean Rating',           'orange'),
    ]

    fig, axes = plt.subplots(1, 5, figsize=(18, 6))

    for ax, (metric, label, color) in zip(axes, metrics):
        bars = ax.bar(
            comparison.index,
            comparison[metric],
            color=[color, 'lightgray'],
            edgecolor='black',
            linewidth=0.5
        )
        for bar, val in zip(bars, comparison[metric]):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + 0.5,
                f'{val:.1f}',
                ha='center', fontsize=9, fontweight='bold'
            )
        ax.set_title(label, fontsize=10, fontweight='bold')
        ax.tick_params(axis='x', rotation=15)

    fig.suptitle(
        'Franchise vs Standalone Movie Performance',
        fontsize=14, fontweight='bold', y=1.02
    )

    save_chart('viz5_franchise_vs_standalone.png')


# ============================================================
# MAIN FUNCTION
# ============================================================

def run_visualize(spark: SparkSession) -> None:
    """
    Entry point for the visualization step.

    Loads analysis CSV into Spark, adds release_year column,
    and generates all 5 charts. Called by main.py Step 5.

    Args:
        spark (SparkSession): Active Spark session.
    """
    logger.info("Starting visualization generation...")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(ANALYSIS_DATA_PATH)
    )

    # Extract release year from date column for trend charts
    df = df.withColumn(
        'release_year',
        F.year(F.to_date(F.col('release_date'), 'yyyy-MM-dd'))
    )

    logger.info(f"Analysis data loaded: {df.count()} rows")

    plot_revenue_vs_budget(df)
    plot_roi_by_genre(df)
    plot_popularity_vs_rating(df)
    plot_yearly_trends(df)
    plot_franchise_vs_standalone(df)

    logger.info(f"All visualizations saved to {OUTPUT_PATH}")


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
        run_visualize(spark)
    finally:
        stop_spark_session(spark)