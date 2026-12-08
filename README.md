# Data Pipelines with Airflow

Welcome to the Data Pipelines with Airflow project! This endeavor will provide you with a solid understanding of Apache Airflow's core concepts. Your task involves creating custom operators to execute essential functions like staging data, populating a data warehouse, and validating data through the pipeline.

To begin, we've equipped you with a project template that streamlines imports and includes four unimplemented operators. These operators need your attention to turn them into functional components of a data pipeline. The template also outlines tasks that must be interconnected for a coherent and logical data flow.

A helper class containing all necessary SQL transformations is at your disposal. While you won't have to write the ETL processes, your responsibility lies in executing them using your custom operators.

## Initiating the Airflow Web Server
Ensure [Docker Desktop](https://www.docker.com/products/docker-desktop/) is installed before proceeding.

If you wish to run Airflow on a port number different from the default, you can create a `.env` file in the repository's home directory and configure the `AIRFLOW_PORT` environment variable. For instance, if you prefer using port number 8027, the content of the `.env` will be

```bash
AIRFLOW_PORT=8027
```

To bring up the entire app stack up, we use [docker-compose](https://docs.docker.com/engine/reference/commandline/compose_up/) as shown below

```bash
docker-compose up -d
```
Visit http://localhost:8080 once all containers are up and running.

## Configuring Connections in the Airflow Web Server UI
![Airflow Web Server UI. Credentials: `airflow`/`airflow`.](assets/login.png)

On the Airflow web server UI, use `airflow` for both username and password.
* Post-login, navigate to **Admin > Connections** to add required connections - specifically, `aws_credentials` and `redshift`.
* Don't forget to start your Redshift cluster via the AWS console.
* After completing these steps, run your DAG to ensure all tasks are successfully executed.

## Getting Started with the Project
1. The project template package comprises three key components:
   * The **DAG template** includes imports and task templates but lacks task dependencies.
   * The **operators** folder with operator templates.
   * A **helper class** for SQL transformations.

1. With these template files, you should see the new DAG in the Airflow UI, with a graph view resembling the screenshot below:
![Project DAG in the Airflow UI](assets/final_project_dag_graph1.png)
You should be able to execute the DAG successfully, but if you check the logs, you will see only `operator not implemented` messages.

## DAG Configuration
In the DAG, add `default parameters` based on these guidelines:
* No dependencies on past runs.
* Tasks are retried three times on failure.
* Retries occur every five minutes.
* Catchup is turned off.
* No email on retry.

Additionally, configure task dependencies to match the flow depicted in the image below:
![Working DAG with correct task dependencies](assets/final_project_dag_graph2.png)

## Developing Operators
To complete the project, build four operators for staging data, transforming data, and performing data quality checks. While you can reuse code from Project 2, leverage Airflow's built-in functionalities like connections and hooks whenever possible to let Airflow handle the heavy lifting.

### Stage Operator
Load any JSON-formatted files from S3 to Amazon Redshift using the stage operator. The operator should create and run a SQL COPY statement based on provided parameters, distinguishing between JSON files. It should also support loading timestamped files from S3 based on execution time for backfills.

### Fact and Dimension Operators
Utilize the provided SQL helper class for data transformations. These operators take a SQL statement, target database, and optional target table as input. For dimension loads, implement the truncate-insert pattern, allowing for switching between insert modes. Fact tables should support append-only functionality.

### Data Quality Operator
Create the data quality operator to run checks on the data using SQL-based test cases and expected results. The operator should raise an exception and initiate task retry and eventual failure if test results don't match expectations.

## Reviewing Starter Code
Before diving into development, familiarize yourself with the following files:
- [plugins/operators/data_quality.py](plugins/operators/data_quality.py)
- [plugins/operators/load_fact.py](plugins/operators/load_fact.py)
- [plugins/operators/load_dimension.py](plugins/operators/load_dimension.py)
- [plugins/operators/stage_redshift.py](plugins/operators/stage_redshift.py)
- [plugins/helpers/sql_queries.py](plugins/helpers/sql_queries.py)
- [dags/final_project.py](dags/final_project.py)

Now you're ready to embark on this exciting journey into the world of Data Pipelines with Airflow!

## Implementation Notes

### Local environment setup
This project was created using my personal laptop, not the provided workspace.
In order to make this work, I had to install a few things.

My setup is
- MacBook Pro, with Apple Silicon M5 processor running macOS Golden Gate 27.2.1.
- Installed container tools
  - Docker and Docker compose (CLI tools)
  - Colima as a container runtime (drop-in replacement for Docker Desktop, which I prefer not to use).
  ```bash
  brew install docker docker-compose colima
  ```
- Set up Colima resources
  ```bash
  colima start --edit
  ```
  Then changed
  ```
  cpu: 4
  disk: 100
  memory: 8
  ```
  and restarted to apply the changes
  ```bash
  colima restart
  ```
- Installed AWS CLI
  ```bash
  brew install awscli
  ```
  I used the CLI to copy the song data from the project bucket to my personal bucket, since CloudShell would time out after a while.

### Prerequisites
1. **Redshift Serverless:** a standard workgroup (not the *Express* configuration, which doesn't support persistent tables).
2. **Tables:** run `create_tables.sql` against the `dev` database before the first DAG run.
3. **S3 source data:** copied from `s3://udacity-dend` into a bucket in the same region as Redshift (`us-east-1`):
   ```
   s3://airflow-cristian-meneses-01/
   ├── log-data/            # user activity events (JSON)
   ├── song-data/           # song metadata (JSON)
   └── log_json_path.json   # JSONPaths mapping for the event files
   ```
4. **Airflow connections** (Admin → Connections):

   | Conn Id | Type | Purpose |
   |---|---|---|
   | `aws_credentials` | Amazon Web Services | IAM user keys Redshift uses to read S3 during `COPY` |
   | `redshift` | Amazon Redshift | Workgroup endpoint, port `5439`, database `dev` |

### Operators
| Operator | Purpose | Key parameters |
|---|---|---|
| `StageToRedshiftOperator` | `COPY` JSON files from S3 into a staging table | `table`, `s3_bucket`, `s3_key` (templated), `json_path`, `region`, `truncate` |
| `LoadFactOperator` | Append the results of a `SELECT` into a fact table | `table`, `sql` |
| `LoadDimensionOperator` | Load a dimension table | `table`, `sql`, `mode` (`truncate-insert` or `append`) |
| `DataQualityOperator` | Run SQL tests and fail on any mismatch | `tests`: list of `{sql, expected, comparison}` |

### DAG
- Runs hourly, `catchup=False`, 3 retries every 5 minutes, no dependency on past runs.
- Data quality checks: every table has rows, and no NULLs in its key column.

### Notes
- `songplays` is append-only, so each run adds rows. Truncate it manually for a clean reload.
- The provided SQL in `helpers/sql_queries.py` is used unchanged, so some tables contain duplicate
  keys from the source dataset (e.g. users who changed between free and paid).
- After changing anything under `plugins/`, restart the Airflow containers so the new code gets loaded.
  ```bash
  docker-compose restart
  ```
