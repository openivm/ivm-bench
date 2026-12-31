"""Run dbt on Fabric with its threads' statements overlapping in one Spark application.

A Fabric Livy session runs its statements one at a time, so dbt's threads only
queue behind each other. Here every statement of a dbt thread goes to the
driver program of ``livy_driver_sessions`` instead, which runs it on that
thread's own Spark session, as the IVM-DS runs do. dbt keeps deciding the order
of the models and what each one runs.

A hook runs its statements one after another on dbt's main thread. It can join
independent ones with ``TOGETHER`` into one statement, whose parts then run at
once, each on a session of its own, and return no rows.
"""
import logging
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from services.livy_driver_sessions import DriverSessions, OutcomeUnknown

TOGETHER = '\n/* together */\n'


def install(livysession, connections, threads, samples_path=None):
    """Route ``LivyCursor.execute`` through driver sessions; return what closes them."""
    from dbt_common.exceptions import DbtDatabaseError

    class Unrepeatable(DbtDatabaseError):
        """The statement may have run, or still runs: the adapter must not send it again."""

    lock, local, opened = threading.Lock(), threading.local(), []

    def execute(cursor, sql, *parameters):
        if parameters:
            sql = sql % parameters
        with lock:
            if not opened:
                # Compiles the driver program once per Livy session; later batches find it.
                driver = DriverSessions(
                    livysession.LivyConnection(cursor.credential, cursor.livy_session),
                    cursor.credential.statement_timeout,
                    samples_path,
                )
                driver.start(threads)
                opened.append(driver)
        if getattr(local, 'worker', None) is None:
            local.worker = opened[0].worker()
        cursor._rows = cursor._schema = None

        def run(worker, part):
            try:
                worker.execute(cursor._getLivySQL(part))
            except (OutcomeUnknown, TimeoutError) as error:
                raise Unrepeatable(str(error)) from error
            except RuntimeError as error:
                # A Spark error, worded as the adapter words its own.
                raise DbtDatabaseError(str(error)) from error

        parts = sql.split(TOGETHER)
        if len(parts) > 1:
            with ThreadPoolExecutor(len(parts)) as pool:
                running = [pool.submit(run, opened[0].worker(), part) for part in parts]
            # All have ended; the first that failed speaks for the statement.
            for ended in running:
                ended.result()
            cursor._rows, cursor._schema = [], []
            return
        run(local.worker, sql)
        cursor._rows = local.worker.rows
        cursor._schema = [
            {'name': name, 'type': kind, 'nullable': nullable} for name, kind, nullable in local.worker.columns
        ]

    retryable = connections._is_retryable_error

    def is_retryable(error):
        # The adapter retries any message with words such as "timeout" in it.
        return '' if isinstance(error, Unrepeatable) else retryable(error)

    livysession.LivyCursor.execute = execute
    connections._is_retryable_error = is_retryable

    def close():
        for driver in opened:
            if not driver.closing:
                driver.close()

    return close


def main():
    from dbt.adapters.fabricspark import connections, livysession

    # Where Spark threw a failed statement goes to stderr, which the server logs.
    logging.basicConfig(stream=sys.stderr, level=logging.ERROR, format='%(message)s', force=True)
    # The profiles give dbt as many threads.
    # A profiled run also records where the driver spends its statements' time.
    timings = os.environ.get('FABRIC_DBT_TIMINGS_PATH')
    samples = timings.replace('fabric-timings-', 'fabric-driver-samples-').replace('.jsonl', '.json') if timings else None
    close = install(livysession, connections, int(os.environ.get('SPARK_DBT_THREADS') or 8), samples)
    try:
        if os.environ.get('FABRIC_DBT_TIMINGS_PATH'):
            # Times the statements as routed here. Ending the driver sessions calls Livy,
            # and those calls are timed too: it must happen before the timings close.
            from services import fabric_dbt_profile
            return fabric_dbt_profile.main(close)
        from dbt.cli.main import dbtRunner
        result = dbtRunner().invoke(sys.argv[1:])
        if result.exception:
            raise result.exception
        return 0 if result.success else 2
    finally:
        close()


if __name__ == '__main__':
    sys.exit(main())
