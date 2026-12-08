from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


class LoadDimensionOperator(BaseOperator):
    """
    Loads a dimension table.

    :param redshift_conn_id: Airflow connection id of the Redshift database
    :param table: target dimension table
    :param sql: SELECT statement whose results will be inserted into the target table
    :param mode: 'truncate-insert' empties the table before loading (default),
        'append' keeps the existing rows and adds the new ones
    """

    # Custom coloring for the task
    ui_color = '#80BD9E'

    # Restrict the modes to these 2 only (as per rubric)
    # - truncate-insert deletes existing data from the table, then inserts new data (delete-load)
    # - append inserts on top of existing data
    MODES = ('truncate-insert', 'append')

    # Creates an INSERT statement by concatenating a target table and a SELECT statement
    insert_sql = """
        INSERT INTO {table}
        {sql}
    """

    def __init__(self,
                 redshift_conn_id='redshift',
                 table='',
                 sql='',
                 mode='truncate-insert',
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)

        # Reject any unsupported modes
        if mode not in self.MODES:
            raise ValueError(f'Invalid mode "{mode}", expected one of {self.MODES}')

        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.sql = sql
        self.mode = mode

    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)

        if self.mode == 'truncate-insert':
            self.log.info('Truncating dimension table %s', self.table)
            redshift.run(f'TRUNCATE TABLE {self.table}')

        self.log.info('Loading dimension table %s (mode=%s)', self.table, self.mode)
        redshift.run(self.insert_sql.format(table=self.table, sql=self.sql))

        row_count = redshift.get_first(f'SELECT COUNT(*) FROM {self.table}')[0]
        self.log.info('Dimension table %s has %s rows', self.table, row_count)
