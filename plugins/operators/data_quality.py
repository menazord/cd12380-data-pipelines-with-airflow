import operator

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


class DataQualityOperator(BaseOperator):
    """
    Runs SQL-based data quality tests and fails if any result doesn't match the test expectation.

    :param redshift_conn_id: Airflow connection id of the Redshift database
    :param tests: list of test cases, each a dict with:
        - 'sql': query returning a single value
        - 'expected': value to compare the result against
        - 'comparison': (optional) one of ==, !=, >, >=, <, <=. Defaults to ==
    """

    # Custom coloring for the task
    ui_color = '#89DA59'

    # Supported comparisons between a test's result and its expected value
    # Maps human readable symbols to Python logical operators
    COMPARISONS = {
        '==': operator.eq,
        '!=': operator.ne,
        '>': operator.gt,
        '>=': operator.ge,
        '<': operator.lt,
        '<=': operator.le,
    }

    def __init__(self,
                 redshift_conn_id='redshift',
                 tests=None,
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)

        self.redshift_conn_id = redshift_conn_id
        self.tests = tests or []

        # Reject an empty test list or an unsupported comparison on DAG load
        if not self.tests:
            raise ValueError('At least one data quality test is required')
        for test in self.tests:
            if test.get('comparison', '==') not in self.COMPARISONS:
                raise ValueError(f'Invalid comparison in test {test}, '
                                 f'expected one of {list(self.COMPARISONS)}')

    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        failures = []

        # Run every test before failing, so the log shows all problems at once!
        for i, test in enumerate(self.tests, start=1):
            sql = test['sql']
            expected = test['expected']
            comparison = test.get('comparison', '==')

            result = redshift.get_first(sql)
            actual = result[0] if result else None

            if actual is not None and self.COMPARISONS[comparison](actual, expected):
                self.log.info('Test %s passed: %s -> %s %s %s',
                              i, sql, actual, comparison, expected)
            else:
                self.log.error('Test %s failed: %s -> got %s, expected %s %s',
                               i, sql, actual, comparison, expected)
                failures.append(f'{sql} (got {actual}, expected {comparison} {expected})')

        # If any failure was detected, fail the task and provide the failures as detail
        if failures:
            raise AirflowException(f'{len(failures)} of {len(self.tests)} data quality '
                                   f'tests failed: {failures}')

        # No failures, no problem :)
        self.log.info('All %s data quality tests passed', len(self.tests))
