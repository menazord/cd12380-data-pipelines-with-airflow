from datetime import timedelta

import pendulum
from airflow.decorators import dag
from airflow.operators.empty import EmptyOperator

from operators import (StageToRedshiftOperator, LoadFactOperator,
                       LoadDimensionOperator, DataQualityOperator)
from helpers import SqlQueries

S3_BUCKET = 'airflow-cristian-meneses-01'
S3_REGION = 'us-east-1'

# Tables checked by the data quality task, mapped to their key column
KEY_COLUMNS = {
    'songplays': 'playid',
    'users': 'userid',
    'songs': 'songid',
    'artists': 'artistid',
    'time': 'start_time',
}

default_args = {
    'owner': 'udacity',
    'start_date': pendulum.datetime(2026, 12, 1, tz='UTC'),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_retry': False,
}


@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='0 * * * *',
    catchup=False,
)
def final_project():

    start_operator = EmptyOperator(task_id='Begin_execution')

    # Load event data from S3 to RedShift
    stage_events_to_redshift = StageToRedshiftOperator(
        task_id='Stage_events',
        redshift_conn_id='redshift',
        aws_credentials_id='aws_credentials',
        table='staging_events',
        s3_bucket=S3_BUCKET,
        s3_key='log-data',
        json_path=f's3://{S3_BUCKET}/log_json_path.json',
        region=S3_REGION,
    )

    # Load song data from S3 to RedShift
    stage_songs_to_redshift = StageToRedshiftOperator(
        task_id='Stage_songs',
        redshift_conn_id='redshift',
        aws_credentials_id='aws_credentials',
        table='staging_songs',
        s3_bucket=S3_BUCKET,
        s3_key='song-data',
        json_path='auto',
        region=S3_REGION,
    )

    # Load the songplays fact table from both songs and events staging tables
    load_songplays_table = LoadFactOperator(
        task_id='Load_songplays_fact_table',
        redshift_conn_id='redshift',
        table='songplays',
        sql=SqlQueries.songplay_table_insert,
    )

    # Load the dimension tables.
    # Using mode='truncate-insert' will replace table contents on every run.
    # Switch to mode='append' to keep existing rows.
    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        redshift_conn_id='redshift',
        table='users',
        sql=SqlQueries.user_table_insert,
        mode='truncate-insert',
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        redshift_conn_id='redshift',
        table='songs',
        sql=SqlQueries.song_table_insert,
        mode='truncate-insert',
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        redshift_conn_id='redshift',
        table='artists',
        sql=SqlQueries.artist_table_insert,
        mode='truncate-insert',
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        redshift_conn_id='redshift',
        table='time',
        sql=SqlQueries.time_table_insert,
        mode='truncate-insert',
    )

    # Check every loaded table has rows and no NULLs in its key column
    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        redshift_conn_id='redshift',
        tests=[
            # For every table in KEY_COLUMNS, validate rows > 0
            *[{'sql': f'SELECT COUNT(*) FROM {table}', 'expected': 0, 'comparison': '>'}
              for table in KEY_COLUMNS],
            # For every table in KEY_COLUMNS, validate NULLS(column) == 0
            *[{'sql': f'SELECT COUNT(*) FROM {table} WHERE {column} IS NULL', 'expected': 0, 'comparison': '=='}
              for table, column in KEY_COLUMNS.items()],
        ],
    )

    end_operator = EmptyOperator(task_id='Stop_execution')

    start_operator >> [stage_events_to_redshift, stage_songs_to_redshift]
    [stage_events_to_redshift, stage_songs_to_redshift] >> load_songplays_table
    load_songplays_table >> [load_user_dimension_table,
                             load_song_dimension_table,
                             load_artist_dimension_table,
                             load_time_dimension_table]
    [load_user_dimension_table,
     load_song_dimension_table,
     load_artist_dimension_table,
     load_time_dimension_table] >> run_quality_checks
    run_quality_checks >> end_operator


final_project_dag = final_project()
