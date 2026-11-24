# Anilist-DB-Project
This project was mainly a practice exercise in grabbing unstructured data and reformatting it into a schema that is much more friendly to building out analytics. There may be additional functionality added in the future but updates will not likely be frequent.

DatasetBuilder.py allows you to query the Anilist GraphQL API based on the start and end year that you feed into it and pull that data into one consolidated file. SchemaBuilder.py takes that data, restructures it, and distributes it into a series of parquet files based on the data model outlined in docs/Schema.png

## Data Info
The parquet files that make up the data model are in `data/datamodel`. The source data is stored in `data/source/anime_full.parquet`. The data in these files were queried on 11/23/2026, the year filters were 1980-2026

## Setup instructions for creating the dataset, only needed if you do not wish to use the data provided (Windows)
1. Clone the Repository

2. Create Virtual Environment:

        python -m venv <insert folder name>

3. Activate Virtual Environment:
        
        <insert folder name>\Scripts\activate

4. Install Dependencies
        
        pip install -r requirements.txt

5. Create `.env` file and copy contents of `.env.example` to it

6. Build Source Dataset (<span style="color:yellow">IMPORTANT:</span> Anilist API uses Rate Limiting, this script can take upwards of 20 minutes depending on the year range due to this, should you attempt to query the API either through another script or through their website while this is running, the rate limit will be triggered and cause parts of the script to fail)
        
        python .\scripts\DatasetBuilder.py

7. Build Schema
        
        python .\scripts\SchemaBuilder.py

## Additional Info
I have tried to ensure that there is thorough exception handling throughout, running these scripts will create corresponding log files in docs/logs that can be reviewed (subsequent executions of the scripts will append to these files with a clear divider).
