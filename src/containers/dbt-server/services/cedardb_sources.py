"""Load the TPC-DI Parquet batches into CedarDB over its PostgreSQL protocol."""

import os
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from services.ducklake_sources import (
    BATCH1_ONLY_TABLES,
    CATEGORY_B_SCHEMAS,
    CDC_TABLES,
    STAGING_CATEGORY_A,
    STAGING_CATEGORY_B,
    _mutation_sql,
    _parquet_files,
    _read_parquet_sql,
    quote_ident,
    quote_literal,
)


def connect():
    import psycopg2

    return psycopg2.connect(
        host=os.environ.get("CEDAR_HOST", "localhost"),
        port=os.environ.get("CEDAR_PORT", "5432"),
        dbname="postgres",
        user="postgres",
        password=os.environ.get("CEDAR_PASSWORD", "ivm-bench-Cedar2026"),
        connect_timeout=10,
        sslmode="disable",
    )


def _create_table(cursor, table, columns):
    type_names = {"TINYINT": "SMALLINT", "DOUBLE": "DOUBLE PRECISION", "FLOAT": "REAL"}
    ddl = ", ".join(
        f"{quote_ident(name.lower())} {type_names.get(datatype, datatype)}"
        for name, datatype in columns
    )
    # sql-catalog: exempt Source DDL uses the Parquet column names and types.
    cursor.execute(f"CREATE TABLE tpcdi.{quote_ident(table)} ({ddl})")


def load_batch(batch_num: int) -> None:
    import duckdb

    if batch_num not in (1, 2, 3):
        raise ValueError(f"Invalid CedarDB batch {batch_num}")
    raw = Path(os.environ.get("RAW_DELTA_DIR", "/data/raw/delta"))
    batch = raw / f"batch{batch_num}"
    inputs = []
    if batch_num == 1:
        for table in BATCH1_ONLY_TABLES:
            projection = '* REPLACE (to_json("Customer")::VARCHAR AS "Customer")' if table == "customer_mgmt" else "*"
            inputs.append((f"batch1_{table}", batch / table, projection))
        for table in STAGING_CATEGORY_A:
            projection = "NULL::VARCHAR AS cdc_flag, NULL::BIGINT AS cdc_dsn, *" if table in CDC_TABLES else "*"
            inputs.append((f"staging_{table}", batch / table, projection))
        if (raw / "audit").exists():
            inputs.append(("audit", raw / "audit", "*"))
    else:
        for table in STAGING_CATEGORY_A + STAGING_CATEGORY_B:
            if (batch / table).exists():
                inputs.append((f"staging_{table}", batch / table, "*"))

    with closing(connect()) as db, duckdb.connect() as parquet, TemporaryDirectory() as work:
        # CedarDB separates DDL from load transactions. Batch 1 always starts fresh.
        with db.cursor() as cursor:
            if batch_num == 1:
                db.autocommit = True
                for schema in ("gold", "silver", "bronze", "tpcdi"):
                    # sql-catalog: exempt Reset the schemas owned by this benchmark stack.
                    cursor.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
                    # sql-catalog: exempt Initialize the schemas owned by this benchmark stack.
                    cursor.execute(f"CREATE SCHEMA {schema}")
                # sql-catalog: exempt Batch-load bookkeeping for retry safety.
                cursor.execute("CREATE TABLE tpcdi.loaded_batches (batch_num integer PRIMARY KEY)")
                for table, path, projection in inputs:
                    columns = parquet.execute(
                        f"DESCRIBE SELECT {projection} FROM {_read_parquet_sql(path, 'duckdb')}"
                    ).fetchall()
                    columns = [
                        (name, "JSONB" if name == "Customer" else datatype)
                        for name, datatype, *_ in columns
                    ]
                    _create_table(cursor, table, columns)
                for table, columns in CATEGORY_B_SCHEMAS.items():
                    _create_table(cursor, f"staging_{table}", columns)
                db.autocommit = False

            with db:
                # sql-catalog: exempt Batch-load bookkeeping for retry safety.
                cursor.execute("SELECT 1 FROM tpcdi.loaded_batches WHERE batch_num = %s", (batch_num,))
                if cursor.fetchone():
                    return
                # sql-catalog: exempt Commit the load marker with the source changes.
                cursor.execute("INSERT INTO tpcdi.loaded_batches VALUES (%s)", (batch_num,))
                for statement in _mutation_sql(batch_num, "cedardb", catalog="")[0]:
                    cursor.execute(statement)
                csv = Path(work) / "load.csv"
                for table, path, projection in inputs:
                    for part in _parquet_files(path):
                        parquet.execute(
                            f"COPY (SELECT {projection} FROM read_parquet({quote_literal(str(part))})) "
                            f"TO {quote_literal(str(csv))} (FORMAT CSV, HEADER false)"
                        )
                        with csv.open("rb") as stream:
                            cursor.copy_expert(f"COPY tpcdi.{quote_ident(table)} FROM STDIN (FORMAT CSV)", stream)
