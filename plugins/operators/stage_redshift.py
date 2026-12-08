from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


class StageToRedshiftOperator(BaseOperator):
    """
    Performs a RedShift COPY statement from a given bucket location to a given table.

    :param redshift_conn_id: Airflow connection id of the Redshift database
    :param aws_credentials_id: Airflow connection id of the AWS credentials
    :param table: target staging table
    :param s3_bucket: source S3 bucket
    :param s3_key: prefix inside the bucket
    :param json_path: 'auto' to match JSON keys to column names, or an absolute s3:// path
        of a JSONPaths file with explicit mappings
    :param region: AWS region of the S3 bucket
    :param truncate: empty the table before loading, so reruns don't duplicate rows
    """

    # For fun
    ui_color = '#358140'

    # Support for template values if needed. For example, the following template would be allowed and processed
    # s3_key='log-data/{{ logical_date.year }}/{{ logical_date.month }}/'
    template_fields = ('s3_key',)

    copy_sql = """
        COPY {table}
        FROM '{s3_path}'
        ACCESS_KEY_ID '{access_key}'
        SECRET_ACCESS_KEY '{secret_key}'
        FORMAT AS JSON '{json_path}'
        REGION '{region}'
    """

    def __init__(self,
                 redshift_conn_id='redshift',
                 aws_credentials_id='aws_credentials',
                 table='',
                 s3_bucket='',
                 s3_key='',
                 json_path='auto',                      # Get column names from JSON keys
                 region='us-east-1',                    # default bucket and RedShift region
                 truncate=True,                         # default to truncate always
                 *args, **kwargs):

        super(StageToRedshiftOperator, self).__init__(*args, **kwargs)

        self.redshift_conn_id = redshift_conn_id
        self.aws_credentials_id = aws_credentials_id
        self.table = table
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.json_path = json_path
        self.region = region
        self.truncate = truncate

    def execute(self, context):
        self.log.info('Getting AWS credentials from connection "%s"', self.aws_credentials_id)
        credentials = AwsBaseHook(aws_conn_id=self.aws_credentials_id,
                                  client_type='s3').get_credentials()

        # Disable SQL logging with log_sql=False to prevent COPY statement logging from leaking the AWS keys
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id, log_sql=False)

        if self.truncate:
            self.log.info('Truncating staging table %s', self.table)
            redshift.run(f'TRUNCATE TABLE {self.table}')

        s3_path = f's3://{self.s3_bucket}/{self.s3_key}'
        self.log.info('Copying %s into %s (json_path=%s, region=%s)',
                      s3_path, self.table, self.json_path, self.region)
        redshift.run(self.copy_sql.format(
            table=self.table,
            s3_path=s3_path,
            access_key=credentials.access_key,
            secret_key=credentials.secret_key,
            json_path=self.json_path,
            region=self.region,
        ))

        row_count = redshift.get_first(f'SELECT COUNT(*) FROM {self.table}')[0]
        self.log.info('Staged %s rows into %s', row_count, self.table)
