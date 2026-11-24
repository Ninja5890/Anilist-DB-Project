from dotenv import load_dotenv
import glob
import logging
import os
import polars as pl
import requests
import time
from tqdm import tqdm
from tqdm.contrib.logging import logging_redirect_tqdm

load_dotenv()

RAW_DIR = os.getenv("RAW_DIR", "./data/raw")
SOURCE_DIR = os.getenv("SOURCE_DIR", "./data/source")
DATAMODEL_DIR = os.getenv("DATAMODEL_DIR", "./data/datamodel")
LOG_DIR = os.getenv("LOG_DIR", "./docs/logs")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(f"{LOG_DIR}/DataSetBuilder.log", mode="a"),
        logging.StreamHandler()
    ]
)

URL = "https://graphql.anilist.co"

# Query to grab the raw anime dataset
ANIME_QUERY = """
query ($page: Int, $startDateGreater: FuzzyDateInt, $startDateLesser: FuzzyDateInt) {
  Page(page: $page, perPage: 50) {
    pageInfo {
      hasNextPage
    }
    media (startDate_greater: $startDateGreater, startDate_lesser: $startDateLesser, type: ANIME, format_in: [TV, TV_SHORT, MOVIE, SPECIAL, OVA, ONA], status_not: NOT_YET_RELEASED) {
      id
      title {
        romaji
        english
      }
      format
      genres
      startDate {
        year
      }
      episodes
      popularity
      weightedScore
      meanScore
      stats {
        scoreDistribution {
          amount
          score
        }
      }
      staff {
        edges {
          id
          role
          node {
            id
            name {
              full
            }
            age
            gender
            dateOfBirth {
              year
            }
            dateOfDeath {
              year
            }
          }
        }
      }
      tags {
        id
        rank
      }
      updatedAt
    }
  }
}
"""

# Query for grabbing the list of genres
GENRE_QUERY = """
query {
  GenreCollection
}
"""

# Query for grabbing the list of tags and their info
TAG_QUERY = """
query {
  MediaTagCollection {
    id
    name
    category
    description
    isAdult
  }
}
"""

REQUESTS_PER_MINUTE = 30
DELAY = 65 / REQUESTS_PER_MINUTE


def build_raw_anime_dataset(start_year, end_year, url, query):
    logging.info("Grabbing main anime dataset")

    for year in tqdm(range(start_year, end_year + 1), desc="Fetching data"):
        page = 1
        year_rows = []

        while True:
            # Define variables for api request, startDateGreater and startDateLesser are exclusive
            variables = {
                "page": page,
                "startDateGreater": str(year - 1) + "1231",
                "startDateLesser": str(year + 1) + "0101"
            }

            try:
                # Request data
                response = requests.post(
                    url,
                    json={"query": query, "variables": variables},
                    timeout=30
                )
                # Check for http errors
                response.raise_for_status()
                
                # Check if there are any errors in the response data, this can happen even with an HTTP 200 response according to the anilist api docs
                response_data = response.json()

                if "errors" in response_data:
                    raise ValueError(f"GraphQL errors: {response_data['errors']}")

                # Place response data into variable
                media = response_data["data"]["Page"]

                # Pull out the media info (a 'media' record in this case refers to an anime)
                year_rows.extend(media["media"])

            # Catch HTTP errors
            except requests.exceptions.RequestException as e:
                logging.error(
                    f"Anime API request failed | Year: {year} | Page: {page} | Error: {e}"
                )
                raise

            # Catches errors for bad data in the api response
            except (KeyError, ValueError, TypeError) as e:
                logging.error(
                    f"Invalid Anime API response | Year: {year} | Page: {page} | Error: {e}"
                )
                raise

            # If we have reached the last page of the year then break the loop
            if not media["pageInfo"]["hasNextPage"]:
                break

            page += 1
            time.sleep(DELAY)

        # Convert current year's data to dataframe
        year_df = pl.DataFrame(year_rows)

        # Flatten date and title fields
        year_df = year_df.with_columns(
            pl.col("title").struct.field("romaji").alias("title_romaji"),
            pl.col("title").struct.field("english").alias("title_english"),
            pl.coalesce(
                pl.col("title").struct.field("english"),  # Grab english if available
                pl.col("title").struct.field("romaji")    # Otherwise grab the romaji (sometimes that is also english and sometimes it's japanese it's inconsistent)
            ).alias("title"),
            pl.col("startDate").struct.field("year").alias("startDate")
        )

        # Create parquet file for current year
        year_df.write_parquet(f"{RAW_DIR}/anime_{year}.parquet")

        logging.info(f"Year {year} completed, ({year_df.height} rows generated)")

    logging.info("Data successfully pulled into yearly files")

    # Merge all yearly files into one unified raw data file
    pl.scan_parquet(f"{RAW_DIR}/anime_*.parquet").sink_parquet(f"{SOURCE_DIR}/anime_full.parquet")

    # Clean up existing yearly files
    for file in glob.glob(f"{RAW_DIR}/anime_*.parquet"):
        os.remove(file)

    logging.info(f"Merged into {SOURCE_DIR}/anime_full.parquet and cleaned up yearly chunks")


def build_genre_collection_dataset(url, query):
    logging.info("Grabbing genre collection dataset")
    try:
        # Request data
        response = requests.post(
            url,
            json={"query": query},
            timeout=30
        )

        response.raise_for_status()

        # Check if there are any errors in the response data, this can happen even with an HTTP 200 response according to anilist api
        response_data = response.json()

        if "errors" in response_data:
            raise ValueError(f"GraphQL errors: {response_data['errors']}")

        # Place response data into variable
        genres = response_data["data"]["GenreCollection"]

        # Create genre dataset and assign IDs to each genre
        genre_df = (
            pl.DataFrame({"genre": genres})
            .sort("genre")
            .with_row_index("genre_id", offset=1)
            .with_columns(
                pl.col("genre_id").cast(pl.Int64)
            )
        )

        genre_df.write_parquet(f"{DATAMODEL_DIR}/genre_ref.parquet")

        logging.info(f"{DATAMODEL_DIR}/genre_ref.parquet successfully built")

    # Catch HTTP errors    
    except requests.exceptions.RequestException as e:
        logging.error(
            f"Genre API request failed | Error: {e}"
        )
        raise
    
    # Catches errors for bad data in the api response
    except (KeyError, ValueError, TypeError) as e:
        logging.error(
            f"Invalid Genre API response | Error: {e}"
        )
        raise


def build_tag_collection_dataset(url, query):
    logging.info("Grabbing tag collection dataset")
    try:
        # Request data
        response = requests.post(
            url,
            json={"query": query},
            timeout=30
        )

        response.raise_for_status()

        # Check if there are any errors in the response data, this can happen even with an HTTP 200 response according to anilist api
        response_data = response.json()

        if "errors" in response_data:
            raise ValueError(f"GraphQL errors: {response_data['errors']}")

        # Place response data into variable
        tags = response_data["data"]["MediaTagCollection"]

        # Create sorted media tag dataset
        tag_df = (
            pl.DataFrame(tags)
            .sort("id")
            .rename({"id": "tag_id",
                    "name": "tag_name",
                    "category": "tag_category",
                    "description": "tag_description",
                    "isAdult": "is_adult"}
            )
        )

        tag_df.write_parquet(f"{DATAMODEL_DIR}/tag_ref.parquet")

        logging.info(f"{DATAMODEL_DIR}/tag_ref.parquet successfully built")

    # Catch HTTP errors
    except requests.exceptions.RequestException as e:
        logging.error(
            f"Tag API request failed | Error: {e}"
        )
        raise
    
    # Catches errors for bad data in the api response
    except (KeyError, ValueError, TypeError) as e:
        logging.error(
            f"Invalid Tag API response | Error: {e}"
        )
        raise


def clean_raw_data():
    #check if there are any raw files
    existing_files = glob.glob(f"{RAW_DIR}/anime_*.parquet")
    while True:
        if existing_files:
            clean = input(
                "Existing raw anime files detected. Would you like to delete them before starting? (y/n): "
            ).strip().lower()

            if clean == "y":
                for file in existing_files:
                    os.remove(file)
                logging.info("Existing raw anime files deleted.")
                break
            if clean == "n":
                logging.info("Existing raw anime files retained.")
                break
            else:
                logging.info("Please enter a valid response")
        else:
            break


def get_date_range():
    while True:
        try:
            start_year = int(input("Enter start year (1940–2026) [press enter for 1940]: ") or 1940) #1979
            end_year = int(input("Enter end year (1940–2026) [press enter for 2026]: ") or 2026)
  
            if 1940 <= start_year <= end_year <= 2026:
                break
  
            print("Invalid range. Years must be between 1940 and 2026, start year must be earlier than end year.")
  
        except ValueError:
            print("Please enter valid whole numbers.")
    return start_year, end_year
  

def main():
    logging.info("=" * 60)
    logging.info("NEW DATASET BUILDER RUN")
    logging.info("=" * 60)

    clean_raw_data()
    start_year, end_year = get_date_range()

    builders = [
        ("Raw anime dataset", lambda: build_raw_anime_dataset(start_year, end_year, URL, ANIME_QUERY)),
        ("Genre collection", lambda: build_genre_collection_dataset(URL, GENRE_QUERY)),
        ("Tag collection", lambda: build_tag_collection_dataset(URL, TAG_QUERY))
    ]

    results = {}
    with logging_redirect_tqdm():
        logging.info("Starting dataset construction")

        for name, builder in builders:
            try:
                builder()
                results[name] = True

            except Exception:
                logging.exception(f"{name} construction failed")
                results[name] = False

        # Report results
        for name, success in results.items():
            if success:
                logging.info(f"{name}: Successfully built")
            else:
                logging.warning(f"{name}: Failed")

        if all(results.values()):
            logging.info("All datasets successfully constructed!")
        else:
            logging.warning("Dataset construction completed with errors.")


if __name__ == "__main__":
    main()
    