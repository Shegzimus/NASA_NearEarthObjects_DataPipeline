# Project Log

## [2024-11-20]

**Time**: `7:48 AM`

- Started building the data pipeline for NASA NeoWs project.
- Worked on setting up the Google Cloud Project.
- Created the service account and it's key.
- Drafted a readme.md file to update much later.
- Need to investigate security practices for pipeline deployment with Cloud Run. Will Docker Swarm be of any good here?
- I wonder if there's a better way to set up Airflow this time.
- I'll test GET requests when I wake up

---


**Time**: `09:52 PM`
- I've tested the API. It works; But the start and end dates need to be exactly 7 days apart.
- I will need to write a logic that loops and adds 7 days to each date parameter before making the next request and appending to a list.
- I plan to extract all NEO data from the Feed, Lookup and Browse tables. Each having their own URLs and query parameters.
- I will need to declare the respective URLs and parameters as constants and try to make one function that can process requests for all three tables with specific arguments to map to those URL-parameters. 

**Time**: `11:12 PM`
- I've taken a look at the dataframe from the first response and there's something I've not quite seen before
- There is a column under which all entries are dictionaries of their own. I need to find a way to extract this column of dictionaries into a dataframe of its own. 

## [2024-11-21]
**Time**: `03:22 AM`
- I found a way
- I initialized an empty list and then looped through each row of the initially extracted dataframe
- I used the itterows() method which allowed me to also get the index (idx) of the actual row data.
- I then narrowed down to the column of interest while keeping the id column from the initial dataframe to help me keep track
- Next, I flatten the nested dictionaries within each entry. Specifically, I flatten the relative_velocity and miss_distance fields. These fields are nested dictionaries, so I use the pop() method to remove them from the entry, and then use update() to add their key-value pairs to the main dictionary. 
- Once the entry is flattened and updated with the asteroid's ID, I append it to the close_approach_expanded list.
- After I’ve processed all the rows and entries, I convert the list close_approach_expanded into a new DataFrame called close_approach_df. 
- I'm not sure if I should leave this process to the transformation pipeline or just have it happen during extraction.
- I need to figure out a way to name each data batch uniquely so that each stream will not overright the local and GCS bucket files.

## [2024-11-22]
**Time**: `03:54 PM`
- I've been able to write a function to generate the time window the GET request needs, based on when the function from the weekly dag is executed
- This pipeline will need two flows/jobs: One for processing historical data and one for processing subsequent weekly batches.
- The load DAG of first job will send historic data to the GCS bucket while the next load DAG of the second job will also upload to the GCS bucket but will additionally append new data to BQ Dataset. 
- I have to put in idempotency checks to ensure coherence and also avoid data gaps.
- A task for an API test will be necessary for the batch stream job. While it isn't for the first.
- I still don't know how I will handle the logs. I need to figure out a balance between best-practice and functionality.

## [2024-11-23]
**Time**: `09:18 PM`
- I tried writing tests for the extract functions. I successfully did this for the generate_date and api test functions. The extract_data_frame_from_response function proves elusive. I will postpone that for now and continue working on the transform functions.
- Testing is not very fun but it's a requirement for professional development. In a way, it bullet-proofs your code such that you don't have to execute functions repeatedly just to test how it works. This is useful since spinning up containers to test functions may not be best practice. Containers should only be tested in performance contexts.
- There is another URL for the same API that I can use to extract a table specically for Asteroid names. I can join this for a more robust data structure.


## [2024-11-24]
**Time**: `04:22 AM`
- I've been able to write some functions to extract the asteroid names table. The API response only holds 20 rows in a page. So I need to paginate through the entire dataset.
- I'm dealing with 1.8k pages and using tqdm, I can see that it will take an hour to complete. Installing Spark seems like an overkill just for the extraction of the historic batch. 
- I need to figure out other ways to optimize the flow of this particular task. My options are chunking, parallel processing and Dask.


**Time**: `05:04 AM`
- The test task is done. The single file is 472mb with over a million rows and 38 columns. The data is astonishing.
- There is a link.self column that has the API key in each row. I should deal with this during the fetch process as it will be memory intensive to parse a million rows with pandas before performing these changes.
- I will also remove the approach column that has dictionaries as entries. Perhaps making schema changes shouldn't require too much memory after this.
- I still can't believe that I have a dataset of every single asteroid discovered and named by mankind. Along with the dates of discovery and when they're expected to approach earth. The analytics potential is incredible.
- When I wake up, I will try to paginate the NEO feed URL. Maybe there's more data available per week than I thought.
- I will have two output data formats: CSV and Parquet. In case a member would like CSV access to the raw data.
- Considering that I will be uploading historic NEO feed data to GCS, and potentially partition or cluster the data, I wonder if it will be better to download multiple CSV/Parquet files for each week versus combining them into one CSV/Parquet file.


**Time**: `06:27 AM`
- I have decided to use Google Cloud Functions and Scheduler instead of Airflow and Docker. 
- I will provision and configure all the solution components using Terraform.
- I will attempt to calculate the cost variance along with the functional benefits of this option, versus using Airflow mit Docker.

**Time**: `07:25 AM`
- I have been refactoring the Terraform config to cater to my new decision
- I just learned that the amount of infrastructure you can provision as code is massive.
- Terraform impresses by being able to not only provision everything the workflow will need to execute (in crazy detail), but it can look at your local directory and even a repository and ship your codes automatically into the google bucket.
- I can even use Terraform to make Cloud Function pip install required packages from a requirements.txt file.
- I have definitely learned something new about Terraform.


## [2024-11-24]
**Time**: `05:15 AM`
- I have decided to write two pipelines. One for historical ETL and another for Batch ETL.
- To do this, I had to refactor the logic of the extraction functions for a historical use case.
- The batch versions should be the same. 
- Once I write those and their respective tests, I can move on to the transformation functions. I have mock data to work with.

## [2024-12-02]
**Time**: `04:02 AM`
- I'm glad I stuck to writing helpers for the various extraction and transformation functions. It was easy to refactor into batch and historical versions by mainly removing loops and changing file paths.
- I was initially worried about getting the latest file path for each batch extraction. But using the file_postfix generated by the time function allows the function to target the last file extracted. There will be no errors provided the extract task in the dag completes before the transformation task.
- Need to refactor the upload function from my fashion image project into something that I can use
- Once I'm done with the functionality and DAGs, I will focus on tests for both the pipeline modules and the terraform files.
- Maybe I should split the modules into batch and historical versions for clarity and hypothetical maintainability.

## [2024-12-28]
**Time**: `04:19 AM`
- I used terraform to create folders within the bucket for historical and batch data. I had to specify an empty content " " to represent an empty folder.
- Two field names were somehow concatenated after using the field names to create schema fields for big query.
- I'm thinking of deploying Prometheus for monitoring purposes.


## [2024-12-29]
**Time**: `07:05 AM`
- I tried to spin up the docker image and containers for the solution.
- After creating the secrets for the API key and service account credentials, I adjusted the .env file to reflect the same.
- I ran into compatibility issues with the pywin32==308 package which is designed for windows but the base image is linux-based. I tried specifying the platform requirements using pywin32==308; sys_platform == "win32" but the airflow-init container rejects it. This seemed to make the CLI commands for the CeleryExecutor in the init process to fail.

**Time**: `10:56 AM`
- Removing the pywin32==308 package from the requirements did the trick. I also had to make sure that the database connection in the .env file pointed to PostgreSQL and not the default SQLite database which Celery was not a fan of.
- I need to not figure out how to fix the broken DAG error due to the api key only being accessible through the docker secrets.


## [2025-01-04]
**Time**: `12:39 PM`
- I decided to mount the .conf files and not use docker secrets.
- On running the containers, I encountered a new error as a result of Airflow timing out because of module imports.
- I needed to figure out a way to leverage lazy imports in my DAG declarations. Using boilerplate functions in the modules did not help.
- I was able to use a different DAG declaration style that let me define sets of tasks as functions. Within these functions I was able to locally import the necessary functions from their respective modules, and then used a parent DAG function to string or wrap the DAG functions together.
- I need to write clear tags so that I can sort them properly on the webserver.

**Time**: `06:28 PM`
- I have decided to refactor the pipeline to exclude processing historical asteroid data until I can figure out a faster way to paginate the requests without exceeding the request limit.
- A small typo (excluding a '.') in the volume config of the docker-compose file not only caused unexpected directory creation, it also copied the google credential as a directory not a file. Of course this caused bucket initialization to fail.
- Going forward, I think I will also bake the credentials into the image while building from the dockerfile.
- Since I have exceeded the request limit after pruning all containers, I will need to wait before I restart the pipeline from the extraction phase.


## [2025-01-05]
**Time**: `03:48 PM`
- The load dag functionality for moving the data from the container to GCS was marked as successful but on bucket inspection, I did not find the files. I'm losing my mind hahaha...
- Maybe there's a problem with the transformation logic that saves the files in the output directory.

## [2025-01-10]
**Time**: `09:09 AM`
- I used opkwargs to insert the wrong argument into the extraction function. Instead of execution_date, I passed in start_date which caused nothing to be passed into the function. No date means nothing was queries so no data was extracted into the container directory.
- After passing the right argument name, the extraction logic worked properly.
- There is still a schema mismatch between bigquery and airflow. 
- Bigquery expect cpp_type INT32 and not INT64.
- I need to device a sure way to generate a bqschema in the form of a json file, from transformed columns and pass that into BQ ahead of the final upload.

## [2026-11-28]
**Overhaul: local-first pipeline and an asteroid globe**

- Picked the project back up. Audit found the old DAGs called the extract/transform functions at
  parse time (`python_callable=func(date)`), swallowed every exception with `print`, mixed relative
  and absolute paths, stored dates as int days with `0.0`/1970 fill values, and fetched the same
  API window twice.
- Replaced `pipelines/` + `utils/` + three DAG files with a small importable package (`neows`) and
  three DAGs on Airflow 3 / LocalExecutor. History is now just backfill of one weekly DAG.
- Storage is local by default (Postgres + file lake); GCS/BigQuery sits behind `BACKEND=gcp`.
- dbt owns the marts (portable between Postgres and BigQuery); the old hard-coded SQL files are gone.
- NeoWs asteroid ids are not JPL SPK-IDs (checked: not a constant offset). Joined orbit data on the
  provisional designation instead: 98.9 % match on the full 2024-2026 backfill.
- Overhead lat/lon from two-body orbit maths, checked against NASA's miss distance (median error
  0.2 %, 95.6 % of 5,236 points within 5 %) and spot-checked against JPL Horizons (about 0.1 degrees).
- Security: nothing secret was ever committed, but the raw parquet embedded the API key in
  `links.self`; raw responses are now scrubbed. The 2024 service-account key still exists locally and
  should be revoked in GCP.
- Observation: the live NeoWs feed now returns far fewer objects for historical weeks than my
  January 2025 pull did (week of 2024-01-01: 43 now, 110 then; every one of the 43 is in the old
  set). The new parser matches the API's own `element_count`, so nothing is lost on our side.
