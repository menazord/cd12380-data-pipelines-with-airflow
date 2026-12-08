from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


class LoadFactOperator(BaseOperator):
    """
    Loads a fact table. Fact tables are append-only and existing rows are never deleted.

    :param redshift_conn_id: Airflow connection id of the Redshift database
    :param table: target fact table
    :param sql: SELECT statement whose results will be inserted into the target table
    """

    # Custom coloring for the task
    ui_color = '#F98866'

    # Creates an INSERT statement by concatenating a target table and a SELECT statement
    insert_sql = """
        INSERT INTO {table}
        {sql}
    """

    def __init__(self,
                 redshift_conn_id='redshift',
                 table='',
                 sql='',
                 *args, **kwargs):

        super(LoadFactOperator, self).__init__(*args, **kwargs)

        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql = sql

    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        rows_before = redshift.get_first(f'SELECT COUNT(*) FROM {self.table}')[0]
        self.log.info('Appending data into fact table %s (%s existing rows)',
                      self.table, rows_before)
        redshift.run(self.insert_sql.format(table=self.table, sql=self.sql))

        rows_after = redshift.get_first(f'SELECT COUNT(*) FROM {self.table}')[0]
        self.log.info('Inserted %s rows into %s (%s total rows)',
                      rows_after - rows_before, self.table, rows_after)
