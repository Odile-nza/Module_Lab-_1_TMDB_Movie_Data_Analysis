# ============================================================
# Spark Session Factory
# ============================================================
# Creates and provides a single shared SparkSession for the
# entire pipeline. Creating multiple sessions is wasteful and
# can cause conflicts — one session per pipeline run only.
# ============================================================

import os
import sys
import logging
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Tell Spark to use the same Python executable that launched
# this script. On Windows, Spark defaults to looking for
# "python3" which does not exist — sys.executable resolves to
# the correct python.exe inside the active venv automatically.
os.environ["PYSPARK_PYTHON"]        = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"]           = "C:\\hadoop"
os.environ["hadoop.home.dir"]       = "C:\\hadoop"


def get_spark_session(app_name: str = "TMDB_Movie_Analysis") -> SparkSession:
    """
    Returns an existing SparkSession or creates a new one.

    Why getOrCreate(): Prevents accidentally starting a second
    Spark context if the function is called more than once.
    Spark raises an error if you try to create two active
    sessions — getOrCreate() safely reuses the existing one.

    Configuration choices:
      - local[*]  : Use all available CPU cores locally.
                    Replace with a cluster URL for production.
      - 2g memory : Sufficient for 18 movies. Increase for
                    larger datasets.
      - Legacy time parser: Required for PySpark < 3.2 to
                    handle date formats consistently.

    Args:
        app_name (str): Name shown in the Spark UI.

    Returns:
        SparkSession: Active Spark session.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        # Suppress verbose Spark INFO logs in the console
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    # Set Spark log level to WARN so our pipeline logs are clear
    spark.sparkContext.setLogLevel("WARN")

    logger.info(
        f"SparkSession active. "
        f"App: {app_name} | "
        f"Spark version: {spark.version}"
    )
    return spark


def stop_spark_session(spark: SparkSession) -> None:
    """
    Stops the SparkSession and releases cluster resources.

    Should always be called at pipeline end — even on failure.
    Put this in a finally block in main.py so it always runs.

    Args:
        spark (SparkSession): The session to stop.
    """
    if spark:
        spark.stop()
        logger.info("SparkSession stopped.")