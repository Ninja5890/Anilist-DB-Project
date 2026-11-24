from dotenv import load_dotenv
import logging
import polars
import os

load_dotenv()

SOURCE_DIR = os.getenv("SOURCE_DIR", "./data/source")
DATAMODEL_DIR = os.getenv("DATAMODEL_DIR", "./data/datamodel")
LOG_DIR = os.getenv("LOG_DIR", "./docs/logs")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(f"{LOG_DIR}/SchemaBuilder.log", mode="a"),
        logging.StreamHandler()
    ]
)

def build_anime_ref(base_df):
    anime_df = (
        base_df
        .select("id", "title", "title_english", "title_romaji", "format", "startDate", "episodes", "updatedAt")
        # updatedAt contains a value in epoch seconds, creating a column to convert that into a readable date
        .with_columns(
            polars.from_epoch("updatedAt", time_unit="s")
            .dt.date()
            .alias("last_updated_date")
        )
        .rename({"id": "anime_id",
                "updatedAt": "last_updated_epoch",
                "startDate": "start_year",
                "episodes": "episode_count"}
        )
    )

    anime_df.write_parquet(f"{DATAMODEL_DIR}/anime_ref.parquet")


def build_anime_metrics(base_df):
    score_df = (
        base_df
        .select("id", "popularity", "weightedScore", "meanScore", "stats")
        .with_columns(
            polars.col("stats")
            .struct.field("scoreDistribution")
            .alias("scoreDistribution")
        )
        .rename({"id": "anime_id",
                "weightedScore": "weighted_score",
                "meanScore": "mean_score"}
        )
        .explode("scoreDistribution")
        .unnest("scoreDistribution") # scoreDistribution contains score and amount fields, this flattens them into columns
    )

    #records with a NULL score serve no purpose in this dataset and can cause data errors, so they are removed
    score_df = score_df.filter(
        polars.col("score").is_not_null()
    )

    #sum up the total number of ratings for a given anime
    score_df = score_df.with_columns(
        polars.sum("amount")
        .over(["anime_id", "popularity", "weighted_score", "mean_score"])
        .alias("total_ratings")
    )
    
    score_pivot = (
        score_df
        .pivot(
            values="amount",            #values to fill cells
            index="anime_id",           #one row per anime
            on="score",                 #create one column per score bucket
            aggregate_function="first"  #take first in case of duplicates
        )
        .rename({str(score): f"{score}_score_count" for score in score_df["score"].unique()}) #rename columns to score_x_ratings
        .fill_null(0) #replace nulls with 0
        #add in the total ratings column at the end
        .join(
            score_df
            .select("anime_id", "popularity", "weighted_score", "mean_score", "total_ratings").unique(),
            on="anime_id",
            how="left"
        )
    )

    score_pivot.write_parquet(f"{DATAMODEL_DIR}/anime_metrics.parquet")


def build_anime_genres(base_df, genre_df):
    anime_genres_df = (
        base_df
        .select("id", "genres")
        .explode("genres")
        .rename({"id": "anime_id",
                "genres": "genre"}
        )
        .join(
            genre_df,
            on="genre",
            how="left"
        )
    )

    anime_genres_df.write_parquet(f"{DATAMODEL_DIR}/anime_genres.parquet")
    

def build_staff_tables(base_df):
    staff_exploded_df = (
        base_df
        .select("id", "staff")
        .rename({"id": "anime_id"})
        .with_columns(
            polars.col("staff").struct.field("edges").alias("edges")
        )
        .drop("staff")
        .explode("edges")
        .with_columns(
            polars.col("edges").struct.field("role").alias("staff_role"),
            polars.col("edges").struct.field("node").struct.field("id").alias("staff_id"),
            polars.col("edges").struct.field("node").struct.field("name").struct.field("full").alias("staff_name"),
            polars.col("edges").struct.field("node").struct.field("age").alias("staff_age"),
            polars.col("edges").struct.field("node").struct.field("gender").alias("staff_gender"),
            polars.col("edges").struct.field("node").struct.field("dateOfBirth").struct.field("year").alias("year_of_birth"),
            polars.col("edges").struct.field("node").struct.field("dateOfDeath").struct.field("year").alias("year_of_death")
        )
        .drop("edges")
    )

    staff_ref_df = (
        staff_exploded_df.select("staff_id", "staff_name", "staff_age", "staff_gender", "year_of_birth", "year_of_death").unique()
    )
    anime_staff_df = (
        staff_exploded_df.select("anime_id", "staff_id", "staff_role").unique()
    )

    staff_ref_df.write_parquet(f"{DATAMODEL_DIR}/staff_ref.parquet")
    anime_staff_df.write_parquet(f"{DATAMODEL_DIR}/anime_staff.parquet")


def build_anime_tags(base_df):
    tag_df = (
        base_df
        .select("id", "tags")
        .explode("tags")
        .with_columns(
            polars.col("tags").struct.field("id").alias("tag_id"),
            polars.col("tags").struct.field("rank").alias("tag_rank")
        )
        .drop("tags")
    )

    tag_df.write_parquet(f"{DATAMODEL_DIR}/anime_tags.parquet")


def main():
    logging.info("=" * 60)
    logging.info("NEW SCHEMA BUILDER RUN")
    logging.info("=" * 60)
    logging.info("Starting schema construction")

    try:
        base_df = polars.read_parquet(f"{SOURCE_DIR}/anime_full.parquet")
        logging.info("anime_full.parquet loaded successfully")
        
        genre_df = polars.read_parquet(f"{DATAMODEL_DIR}/genre_ref.parquet")
        logging.info("genre_ref.parquet loaded successfully")

    except Exception:
        logging.exception("Failed to load source datasets")
        return

    builders = [
        ("Anime ref", lambda: build_anime_ref(base_df)),
        ("Anime metrics", lambda: build_anime_metrics(base_df)),
        ("Anime genres", lambda: build_anime_genres(base_df, genre_df)),
        ("Staff tables", lambda: build_staff_tables(base_df)),
        ("Anime tags", lambda: build_anime_tags(base_df))
    ]

    results = {}

    for name, builder in builders:
        try:
            builder()
            results[name] = True
            
        except Exception:
            logging.exception(f"{name} construction failed")
            results[name] = False

    logging.info("Schema construction summary:")

    for name, success in results.items():
        if success:
            logging.info(f"{name}: Successfully built")
        else:
            logging.warning(f"{name}: Failed")

    if all(results.values()):
        logging.info("All schema tables successfully constructed!")
    else:
        logging.warning("Schema construction completed with errors.")


if __name__ == "__main__":
    main()
