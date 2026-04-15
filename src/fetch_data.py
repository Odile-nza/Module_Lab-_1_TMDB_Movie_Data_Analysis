# ============================================================
# Step 1: Data Extraction
# ============================================================
# Fetches raw movie data AND credits from the TMDB API in a
# single request per movie using append_to_response.
# ============================================================

import time
import logging
import requests
import pandas as pd

from config import (
    API_KEY,
    BASE_URL,
    MOVIE_IDS,
    REQUEST_TIMEOUT,
    REQUEST_DELAY,
    MAX_RETRIES,
    RAW_DATA_PATH
)

logger = logging.getLogger(__name__)

# Number of top cast members to extract from the credits list.
# Why 10: the full cast can have 50+ members including extras.
# Top 10 captures the most prominent cast ordered by billing.
TOP_CAST_COUNT = 10


# ============================================================
# FETCH SINGLE MOVIE + CREDITS IN ONE REQUEST
# ============================================================

def fetch_movie(movie_id: int) -> dict | None:
    """
    Fetches movie details AND credits for a single movie
    in one API call using TMDB's append_to_response feature.

    The response JSON contains all normal movie fields PLUS
    a nested 'credits' key containing cast and crew lists.
    The extract_credits() function then flattens those into
    top-level columns before saving.

    Args:
        movie_id (int): The unique TMDB ID of the movie.

    Returns:
        dict: Combined movie + credits data if successful.
        None: If all retries fail or movie is not found.
    """
    # append_to_response=credits bundles the credits endpoint
    # into the same response — one HTTP call instead of two
    url = (
        f"{BASE_URL}/{movie_id}"
        f"?api_key={API_KEY}"
        f"&append_to_response=credits"
    )

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = requests.get(url, timeout=REQUEST_TIMEOUT)

            if response.status_code == 200:
                return response.json()

            elif response.status_code == 404:
                logger.warning(
                    f"Movie ID {movie_id} not found (404). Skipping."
                )
                return None

            elif response.status_code == 429:
                wait_time = 2 ** attempt
                logger.warning(
                    f"Rate limited on movie {movie_id}. "
                    f"Waiting {wait_time}s before retry "
                    f"{attempt}/{MAX_RETRIES}."
                )
                time.sleep(wait_time)

            else:
                logger.warning(
                    f"Unexpected status {response.status_code} "
                    f"for movie {movie_id}. "
                    f"Attempt {attempt}/{MAX_RETRIES}."
                )

        except requests.exceptions.Timeout:
            logger.warning(
                f"Timeout fetching movie {movie_id}. "
                f"Attempt {attempt}/{MAX_RETRIES}."
            )

        except requests.exceptions.ConnectionError:
            logger.warning(
                f"Connection error for movie {movie_id}. "
                f"Attempt {attempt}/{MAX_RETRIES}."
            )

        except requests.exceptions.RequestException as e:
            logger.error(
                f"Request error for movie {movie_id}: {e}. "
                f"Attempt {attempt}/{MAX_RETRIES}."
            )

        if attempt < MAX_RETRIES:
            time.sleep(2 ** attempt)

    logger.error(
        f"Failed to fetch movie {movie_id} "
        f"after {MAX_RETRIES} attempts. Skipping."
    )
    return None


# ============================================================
# FLATTEN CREDITS INTO THE MOVIE DICT
# ============================================================

def extract_credits(movie_data: dict) -> dict:
    """
    Pulls cast and crew data out of the nested 'credits' key
    and promotes them to top-level fields in the movie dict.

    Why flatten here rather than in clean_data:
    Keeping raw data flat (one key per value) makes it
    straightforward to save as CSV and reload cleanly.
    Nested dicts inside a DataFrame cell cause problems
    when writing to CSV.

    After this function the dict has four new keys:
        cast       — pipe-separated top N cast names
        cast_size  — total number of cast members
        director   — name of the first credited director
        crew_size  — total number of crew members

    The original 'credits' key is removed to keep the
    raw CSV clean.

    Args:
        movie_data (dict): Raw response from TMDB API
                           containing a nested 'credits' key.

    Returns:
        dict: Movie dict with credits flattened to top level.
    """
    credits = movie_data.pop('credits', {})

    cast_list = credits.get('cast', [])
    crew_list = credits.get('crew', [])

    # Top N cast names joined by pipe separator
    # Why pipe: some actor names contain commas
    movie_data['cast'] = '|'.join(
        member['name']
        for member in cast_list[:TOP_CAST_COUNT]
    )

    # Total cast count (not just the top N)
    movie_data['cast_size'] = len(cast_list)

    # First crew member whose job is exactly "Director"
    # next() with None default avoids StopIteration if
    # no director is listed
    movie_data['director'] = next(
        (
            member['name']
            for member in crew_list
            if member.get('job') == 'Director'
        ),
        None
    )

    # Total crew count
    movie_data['crew_size'] = len(crew_list)

    return movie_data


# ============================================================
# FETCH ALL MOVIES
# ============================================================

def fetch_all_movies(movie_ids: list) -> list:
    """
    Fetches movie details + credits for every ID in the list.

    Each call to fetch_movie() returns one combined response.
    extract_credits() flattens the nested credits data before
    the dict is appended to the results list.

    Args:
        movie_ids (list): List of TMDB movie IDs to fetch.

    Returns:
        list: List of flattened movie + credits dictionaries.
    """
    movies = []

    for idx, movie_id in enumerate(movie_ids, start=1):
        logger.info(
            f"Fetching movie {idx}/{len(movie_ids)} — ID: {movie_id}"
        )

        data = fetch_movie(movie_id)

        if data:
            # Flatten credits into the movie dict before storing
            data = extract_credits(data)
            movies.append(data)

        time.sleep(REQUEST_DELAY)

    logger.info(
        f"Successfully fetched {len(movies)}/{len(movie_ids)} movies."
    )
    return movies


# ============================================================
# SAVE TO CSV
# ============================================================

def save_raw_data(movies: list) -> pd.DataFrame:
    """
    Converts the list of movie + credits dicts to a DataFrame
    and saves it as a CSV file for the next pipeline step.

    Because credits are already flattened to top-level keys,
    the DataFrame will contain cast, cast_size, director and
    crew_size columns alongside all movie detail columns —
    no separate enrichment step needed.

    Args:
        movies (list): List of flattened movie dictionaries.

    Returns:
        pd.DataFrame: The raw movie DataFrame.
    """
    df = pd.DataFrame.from_records(movies)

    df.to_csv(RAW_DATA_PATH, index=False)

    logger.info(f"Raw data saved to {RAW_DATA_PATH}")
    logger.info(f"Shape: {df.shape}")
    logger.info(f"Columns: {list(df.columns)}")

    return df


# ============================================================
# MAIN FUNCTION
# ============================================================

def run_fetch_data():
    """
    Entry point for the data extraction step.

    Fetches all movies with credits in one pass and saves
    the combined raw data. Called by main.py as Step 1.

    fetch_credits.py is no longer needed — credits are
    included in this step via append_to_response.
    """
    logger.info("Starting data extraction from TMDB API...")
    logger.info("Credits will be fetched in the same request (append_to_response).")

    movies = fetch_all_movies(MOVIE_IDS)

    if not movies:
        raise ValueError(
            "No movies fetched. "
            "Check API key and internet connection."
        )

    df = save_raw_data(movies)

    logger.info(
        f"Data extraction complete. "
        f"{len(movies)} movies saved with credits included."
    )
    return df


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )
    run_fetch_data()