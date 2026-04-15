# TMDB Movie Analysis Pipeline

A data engineering pipeline that fetches movie data from the [TMDB API](https://www.themoviedb.org/documentation/api), cleans and transforms it using **PySpark**, computes key performance indicators, and generates visualizations.

---

## Pipeline Overview

```
TMDB API ──► fetch_data.py ──► clean_data.py ──► analysis.py ──► visualize.py
             (ingestion)        (PySpark clean)    (KPIs)          (charts)
```

| Step | File | Description |
|------|------|-------------|
| 1 | `src/fetch_data.py` | Fetches movie details **and** credits in one API call using `append_to_response` |
| 2 | `src/clean_data.py` | Cleans and transforms raw data using PySpark — type casting, null handling, nested JSON extraction |
| 3 | `src/analysis.py` | Calculates KPIs (profit, ROI), ranks movies, compares franchises and directors |
| 4 | `src/visualize.py` | Generates 5 Matplotlib charts from Spark-aggregated data |

---

## Project Structure

```
tmdb-movie-analysis/
├── src/
│   ├── __init__.py
│   ├── fetch_data.py          # Step 1 — API ingestion + credits
│   ├── clean_data.py          # Step 2 — PySpark cleaning
│   ├── analysis.py            # Step 3 — KPI analysis
│   └── visualize.py           # Step 4 — Matplotlib charts
├── data/
│   ├── raw/                   # movies_raw.csv  (gitignored)
│   └── processed/             # movies_processed.csv, movies_analysis.csv (gitignored)
├── outputs/                   # chart PNGs (gitignored)
├── spark_session.py           # shared SparkSession factory
├── config.py                  # API key, paths, constants
├── main.py                    # pipeline entry point
├── requirements.txt
├── .env                       # TMDB_API_KEY — never committed
└── .gitignore
```

---

## Setup

### 1. Clone the repository
```bash
git clone https://github.com/Odile-nza/Module_Lab-_1_TMDB_Movie_Data_Analysis.git
cd Module_Lab-_1_TMDB_Movie_Data_Analysis
```

### 2. Create and activate a virtual environment
```bash
python -m venv venv

source venv/bin/activate        # Mac / Linux
venv\Scripts\activate           # Windows
```

### 3. Install dependencies
```bash
pip install -r requirements.txt
```

> **Java required:** PySpark needs Java 8 or 11.
> Check with `java -version`. Download from [adoptium.net](https://adoptium.net) if needed.
>
> **Windows users:** Download `winutils.exe` from
> [github.com/cdarlint/winutils](https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe)
> and place it in `C:\hadoop\bin\`. The `spark_session.py` sets `HADOOP_HOME` automatically.

### 4. Set your TMDB API key
Create a `.env` file in the project root:
```
TMDB_API_KEY=your_api_key_here
```
Get a free key at [themoviedb.org/settings/api](https://www.themoviedb.org/settings/api).

### 5. Run the pipeline
```bash
python main.py
```

Logs are printed to the console and saved to `pipeline.log`.
Charts are saved to `outputs/`.

---

## Dataset

- **309 movie IDs** fetched from the TMDB API
- **307 movies** retained after cleaning (2 dropped for insufficient data)
- **22 columns** in the final dataset
- Covers films from **1988 to 2024** across multiple genres
- Includes Bruce Willis filmography, Quentin Tarantino filmography, major franchises, and blockbusters

### Data quality summary

| Column | Null count | Note |
|--------|-----------|------|
| `budget_musd` | 161 | TMDB often omits financial data for older films |
| `revenue_musd` | 147 | Same as above |
| `tagline` | 103 | Optional field |
| `belongs_to_collection` | 252 | Null = standalone movie |
| `director` | 13 | Some films have no director credit listed |
| `vote_average` | 18 | Set to null where vote_count = 0 |

---

## KPI Results

### Highest Revenue

| Rank | Title | Director | Revenue (MUSD) | Budget (MUSD) | Profit (MUSD) | ROI |
|------|-------|----------|---------------|--------------|--------------|-----|
| 1 | Avatar | James Cameron | 2,923.71 | 237.0 | 2,686.71 | 12.34x |
| 2 | Avengers: Endgame | Anthony Russo | 2,799.44 | 356.0 | 2,443.44 | 7.86x |
| 3 | Titanic | James Cameron | 2,264.16 | 200.0 | 2,064.16 | 11.32x |
| 4 | Star Wars: The Force Awakens | J.J. Abrams | 2,068.22 | 245.0 | 1,823.22 | 8.44x |
| 5 | Avengers: Infinity War | Anthony Russo | 2,052.42 | 300.0 | 1,752.42 | 6.84x |

### Highest Budget

| Rank | Title | Director | Budget (MUSD) | Revenue (MUSD) | Profit (MUSD) |
|------|-------|----------|--------------|---------------|--------------|
| 1 | Avengers: Endgame | Anthony Russo | 356.0 | 2,799.44 | 2,443.44 |
| 2 | Star Wars: The Last Jedi | Rian Johnson | 300.0 | 1,332.70 | 1,032.70 |
| 3 | Avengers: Infinity War | Anthony Russo | 300.0 | 2,052.42 | 1,752.42 |
| 4 | The Lion King | Jon Favreau | 260.0 | 1,662.02 | 1,402.02 |
| 5 | Star Wars: The Force Awakens | J.J. Abrams | 245.0 | 2,068.22 | 1,823.22 |

### Highest Profit

| Rank | Title | Director | Profit (MUSD) | Budget (MUSD) | Revenue (MUSD) |
|------|-------|----------|--------------|--------------|---------------|
| 1 | Avatar | James Cameron | 2,686.71 | 237.0 | 2,923.71 |
| 2 | Avengers: Endgame | Anthony Russo | 2,443.44 | 356.0 | 2,799.44 |
| 3 | Titanic | James Cameron | 2,064.16 | 200.0 | 2,264.16 |
| 4 | Star Wars: The Force Awakens | J.J. Abrams | 1,823.22 | 245.0 | 2,068.22 |
| 5 | Avengers: Infinity War | Anthony Russo | 1,752.42 | 300.0 | 2,052.42 |

### Lowest Profit

| Rank | Title | Director | Profit (MUSD) | Budget (MUSD) | Revenue (MUSD) |
|------|-------|----------|--------------|--------------|---------------|
| 1 | Kill Bill: The Whole Bloody Affair | Quentin Tarantino | -49.19 | 55.0 | 5.81 |
| 2 | Hudson Hawk | Michael Lehmann | -47.78 | 65.0 | 17.22 |
| 3 | Hart's War | Gregory Hoblit | -37.71 | 70.0 | 32.29 |
| 4 | Grindhouse | Quentin Tarantino | -34.58 | 60.0 | 25.42 |
| 5 | North | Rob Reiner | -32.82 | 40.0 | 7.18 |

### Highest ROI (budget >= $10M only)

| Rank | Title | Director | ROI | Budget (MUSD) | Revenue (MUSD) |
|------|-------|----------|-----|--------------|---------------|
| 1 | The Sixth Sense | M. Night Shyamalan | 16.82x | 40.0 | 672.80 |
| 2 | Glass | M. Night Shyamalan | 12.35x | 20.0 | 247.00 |
| 3 | Avatar | James Cameron | 12.34x | 237.0 | 2,923.71 |
| 4 | Titanic | James Cameron | 11.32x | 200.0 | 2,264.16 |
| 5 | Jurassic World | Colin Trevorrow | 11.14x | 150.0 | 1,671.54 |

### Lowest ROI (budget >= $10M only)

| Rank | Title | Director | ROI | Budget (MUSD) | Revenue (MUSD) |
|------|-------|----------|-----|--------------|---------------|
| 1 | Fortress | James Cullen Bressack | 0.003x | 20.0 | 0.05 |
| 2 | Fortress: Sniper's Eye | Josh Sternfeld | 0.003x | 22.0 | 0.07 |
| 3 | Assassination of a High School President | Brett Simon | 0.006x | 11.5 | 0.07 |
| 4 | Midnight in the Switchgrass | Randall Emmett | 0.015x | 15.0 | 0.23 |
| 5 | Cosmic Sin | Edward Drake | 0.017x | 20.0 | 0.35 |

### Most Voted

| Rank | Title | Director | Vote Count | Rating |
|------|-------|----------|-----------|--------|
| 1 | The Avengers | Joss Whedon | 37,181 | 7.998 |
| 2 | Avatar | James Cameron | 33,769 | 7.601 |
| 3 | Avengers: Infinity War | Anthony Russo | 31,728 | 8.233 |
| 4 | Pulp Fiction | Quentin Tarantino | 29,985 | 8.486 |
| 5 | Django Unchained | Quentin Tarantino | 27,828 | 8.190 |

### Highest Rated (>= 10 votes)

| Rank | Title | Director | Rating | Vote Count |
|------|-------|----------|--------|-----------|
| 1 | The Making of 'Kill Bill Vol. 2' | Shannon McIntosh | 9.000 | 12 |
| 2 | Pulp Fiction | Quentin Tarantino | 8.486 | 29,985 |
| 3 | Ennio | Giuseppe Tornatore | 8.295 | 376 |
| 4 | Avengers: Endgame | Anthony Russo | 8.234 | 27,489 |
| 5 | Avengers: Infinity War | Anthony Russo | 8.233 | 31,728 |

### Lowest Rated (>= 10 votes)

| Rank | Title | Director | Rating | Vote Count |
|------|-------|----------|--------|-----------|
| 1 | Cosmic Sin | Edward Drake | 4.000 | 578 |
| 2 | Breach | John Suits | 4.174 | 689 |
| 3 | My Name Is Modesty | Scott Spiegel | 4.200 | 44 |
| 4 | Wrong Place | Mike Burns | 4.300 | 101 |
| 5 | Vice | Brian A. Miller | 4.357 | 577 |

### Most Popular

| Rank | Title | Director | Popularity | Rating |
|------|-------|----------|-----------|--------|
| 1 | The Avengers | Joss Whedon | 49.52 | 7.998 |
| 2 | Star Wars: The Last Jedi | Rian Johnson | 48.21 | 6.755 |
| 3 | Avengers: Infinity War | Anthony Russo | 42.63 | 8.233 |
| 4 | Avatar | James Cameron | 36.25 | 7.601 |
| 5 | Frozen II | Jennifer Lee | 33.75 | 7.233 |

---

## Franchise vs Standalone Comparison

| Movie Type | Count | Mean Revenue (MUSD) | Median ROI | Mean Budget (MUSD) | Mean Popularity | Mean Rating |
|-----------|-------|--------------------|-----------|--------------------|----------------|-------------|
| Franchise | 55 | 591.80 | 3.97x | 97.98 | 9.79 | 6.56 |
| Standalone | 252 | 100.74 | 1.20x | 36.99 | 2.26 | 6.41 |

> Franchise films generate **5.9x more mean revenue** and have **3.3x higher median ROI** than standalone films.

---

## Top 10 Franchises by Total Revenue

| Franchise | Movies | Total Budget (MUSD) | Total Revenue (MUSD) | Mean Revenue (MUSD) | Mean Rating |
|-----------|--------|--------------------|--------------------|---------------------|-------------|
| The Avengers Collection | 4 | 1,111.0 | 7,776.07 | 1,944.02 | 7.93 |
| Star Wars Collection | 2 | 545.0 | 3,400.92 | 1,700.46 | 7.00 |
| Jurassic Park Collection | 2 | 320.0 | 2,982.01 | 1,491.00 | 6.62 |
| Avatar Collection | 1 | 237.0 | 2,923.71 | 2,923.71 | 7.60 |
| Frozen Collection | 2 | 300.0 | 2,727.90 | 1,363.95 | 7.24 |
| The Lion King Collection | 1 | 260.0 | 1,662.02 | 1,662.02 | 7.10 |
| Fast and Furious Collection | 1 | 190.0 | 1,515.40 | 1,515.40 | 7.22 |
| Die Hard Collection | 5 | 390.0 | 1,435.09 | 287.02 | 6.81 |
| Black Panther Collection | 1 | 200.0 | 1,349.93 | 1,349.93 | 7.36 |
| Harry Potter Collection | 1 | 125.0 | 1,341.51 | 1,341.51 | 8.08 |

---

## Top 10 Directors by Total Revenue

| Director | Movies | Total Revenue (MUSD) | Mean Rating |
|----------|--------|---------------------|-------------|
| James Cameron | 2 | 5,187.87 | 7.75 |
| Anthony Russo | 2 | 4,851.85 | 8.23 |
| Joss Whedon | 2 | 2,924.22 | 7.63 |
| J.J. Abrams | 1 | 2,068.22 | 7.25 |
| Quentin Tarantino | 14 | 1,981.63 | 7.63 |
| Colin Trevorrow | 1 | 1,671.54 | 6.70 |
| Jon Favreau | 1 | 1,662.02 | 7.10 |
| James Wan | 1 | 1,515.40 | 7.22 |
| Jennifer Lee | 1 | 1,453.68 | 7.23 |
| M. Night Shyamalan | 4 | 1,446.37 | 7.28 |

---

## Search Results

### Search 1 — Action movies starring Bruce Willis (sorted by rating, highest first)

**69 films found.** Top 5:

| Title | Genres | Director | Rating | Runtime |
|-------|--------|----------|--------|---------|
| Die Hard | Action\|Thriller | John McTiernan | 7.808 | 132 min |
| The Fifth Element | Sci-Fi\|Action\|Adventure | Luc Besson | 7.566 | 126 min |
| Die Hard: With a Vengeance | Action\|Thriller | John McTiernan | 7.277 | 128 min |
| Die Hard 2 | Action\|Thriller | Renny Harlin | 6.968 | 124 min |
| Looper | Action\|Thriller\|Sci-Fi | Rian Johnson | 6.906 | 118 min |

### Search 2 — Uma Thurman directed by Quentin Tarantino (sorted by runtime, shortest first)

**5 films found:**

| Title | Genres | Rating | Runtime |
|-------|--------|--------|---------|
| The Lost Chapter: Yuki's Revenge | Action\|Animation\|Fantasy | 6.071 | 10 min |
| Kill Bill: Vol. 1 | Action\|Crime | 7.972 | 111 min |
| Kill Bill: Vol. 2 | Action\|Crime\|Thriller | 7.877 | 136 min |
| Pulp Fiction | Thriller\|Crime\|Comedy | 8.486 | 154 min |
| Kill Bill: The Whole Bloody Affair | Action\|Crime | 8.100 | 253 min |

---

## Visualizations

All charts saved to `outputs/` after running the pipeline:

| File | Description |
|------|-------------|
| `viz1_revenue_vs_budget.png` | Revenue vs Budget trend lines by year |
| `viz2_roi_by_genre.png` | Average ROI per genre — horizontal bar chart |
| `viz3_popularity_vs_rating.png` | Popularity vs Rating scatter — franchise vs standalone coloured |
| `viz4_yearly_trends.png` | Yearly box office trends with movie count overlay |
| `viz5_franchise_vs_standalone.png` | Side-by-side KPI comparison — franchise vs standalone |

---

## Key Insights

1. **James Cameron** has the highest total revenue ($5.19B) from just 2 films — both Avatar and Titanic remain all-time box office leaders.
2. **The Sixth Sense** achieves the highest ROI (16.82x) — a $40M budget returning $672M.
3. **Franchise films** generate 5.9x more mean revenue than standalones with a 3.3x higher median ROI.
4. **Quentin Tarantino** directed 14 films in this dataset — 5th in total revenue ($1.98B) with a strong mean rating of 7.63.
5. **Pulp Fiction** is the 2nd highest rated film (8.486) and 4th most voted (29,985 votes) despite a tiny $8M budget.
6. **Bruce Willis** appears in 69 action films in this dataset — Die Hard remains his highest rated at 7.808.
7. Financial data is **missing for 52% of films** — TMDB does not always publish budget/revenue for older or lower-profile productions.

---

## Technologies

| Tool | Purpose |
|------|---------|
| PySpark 4.1.1 | Distributed data cleaning, transformation, KPI computation |
| requests | TMDB REST API ingestion |
| pandas | Bridge layer for writing CSV and feeding Matplotlib |
| Matplotlib | Chart generation |
| python-dotenv | Secure API key loading from `.env` |
| Python logging | Structured pipeline observability |

---

