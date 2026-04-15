import logging
import os
import sys

# ============================================================
# LOGGING CONFIGURATION
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("pipeline.log")
    ]
)

logger = logging.getLogger(__name__)

# ============================================================
# IMPORT PIPELINE STEPS
# ============================================================

from spark_session  import get_spark_session, stop_spark_session
from src.fetch_data import run_fetch_data
from src.clean_data import run_clean_data
from src.analysis   import run_analysis
from src.visualize  import run_visualize

# fetch_credits is no longer imported — credits are now
# fetched together with movie details in fetch_data.py
# using TMDB's append_to_response parameter.

# ============================================================
# CREATE REQUIRED FOLDERS
# ============================================================

def create_folders():
    """
    Creates required project folders if they do not exist.
    """
    folders = ["data/raw", "data/processed", "outputs"]
    for folder in folders:
        os.makedirs(folder, exist_ok=True)
    logger.info("Project folders verified.")

# ============================================================
# MAIN PIPELINE
# ============================================================

def main():
    """
    Orchestrates the TMDB Movie Analysis pipeline.

    Pipeline steps:
        1. Fetch raw movie data + credits from TMDB API
           (combined in one request via append_to_response)
        2. Clean and transform the raw data with Spark
        3. Calculate KPIs and perform analysis with Spark
        4. Generate visualizations

    The SparkSession is created once and passed into every
    step that needs it. The finally block guarantees
    spark.stop() always runs — even on failure.
    """
    logger.info("=" * 60)
    logger.info("TMDB MOVIE ANALYSIS PIPELINE STARTED")
    logger.info("=" * 60)

    create_folders()

    spark = get_spark_session()

    try:
        # Step 1 — Fetch movie data + credits in one API call
        logger.info("Step 1/4 — Fetching movie data and credits from TMDB API...")
        run_fetch_data()
        logger.info("Step 1/4 — Complete.")

        # Step 2 — Clean and transform with Spark
        logger.info("Step 2/4 — Cleaning and transforming data...")
        run_clean_data(spark)
        logger.info("Step 2/4 — Complete.")

        # Step 3 — KPI analysis with Spark
        logger.info("Step 3/4 — Running KPI analysis...")
        run_analysis(spark)
        logger.info("Step 3/4 — Complete.")

        # Step 4 — Visualizations
        logger.info("Step 4/4 — Generating visualizations...")
        run_visualize(spark)
        logger.info("Step 4/4 — Complete.")

        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("=" * 60)

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        logger.error("Pipeline stopped. Check logs for details.")
        raise

    finally:
        stop_spark_session(spark)

# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()