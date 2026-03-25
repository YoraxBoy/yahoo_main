from __future__ import annotations

import logging
from datetime import date
from typing import Optional

import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)


class DataLoader:
    table_value_types = {
        "open": "DOUBLE PRECISION",
        "high": "DOUBLE PRECISION",
        "low": "DOUBLE PRECISION",
        "close": "DOUBLE PRECISION",
        "adj_close": "DOUBLE PRECISION",
        "volume": "BIGINT",
    }

    def __init__(self):
        self.db_config = {
            "dbname": "tj_capital",
            "user": "postgres",
            "password": "kolo",
            # "password": os.getenv("DB_PASSWORD"),
            "host": "185.8.166.8",
            "port": "5432",
        }

        if not self.db_config["password"]:
            raise ValueError("Database password not set. Please define DB_PASSWORD in .env file.")

    def _validate_table_name(self, table_name: str) -> str:
        if table_name not in self.table_value_types:
            supported_tables = ", ".join(self.table_value_types)
            raise ValueError(f"Unsupported table '{table_name}'. Supported tables: {supported_tables}")
        return self.table_value_types[table_name]

    def _validate_property_tables(
        self,
        property_tables: dict[str, pd.DataFrame],
    ) -> dict[str, pd.DataFrame]:
        if not property_tables:
            raise ValueError("No property tables were provided for load.")

        unexpected_tables = sorted(set(property_tables) - set(self.table_value_types))
        if unexpected_tables:
            raise ValueError(f"Unexpected property tables: {unexpected_tables}")

        return property_tables

    def _validate_input_df(self, table_name: str, df: pd.DataFrame) -> pd.DataFrame:
        self._validate_table_name(table_name)

        if "date" not in df.columns:
            raise ValueError(f"Table {table_name} is missing the required 'date' column.")

        cleaned_df = df.copy()
        cleaned_df.columns = [str(column) for column in cleaned_df.columns]

        if cleaned_df.columns.duplicated().any():
            duplicate_columns = cleaned_df.columns[cleaned_df.columns.duplicated()].tolist()
            raise ValueError(f"Table {table_name} has duplicate columns: {duplicate_columns}")

        value_columns = [column for column in cleaned_df.columns if column != "date"]
        if not value_columns:
            raise ValueError(f"Table {table_name} requires at least one ticker column.")

        cleaned_df = cleaned_df[["date"] + value_columns]
        cleaned_df["date"] = pd.to_datetime(cleaned_df["date"]).dt.date

        for column in value_columns:
            cleaned_df[column] = pd.to_numeric(cleaned_df[column], errors="coerce")

        return cleaned_df

    def _prepare_records(self, table_name: str, df: pd.DataFrame) -> list[tuple]:
        records: list[tuple] = []

        for row in df.itertuples(index=False, name=None):
            prepared_row = []
            for index, value in enumerate(row):
                if pd.isna(value):
                    prepared_row.append(None)
                    continue

                python_value = value.item() if hasattr(value, "item") else value
                if index > 0 and table_name == "volume":
                    prepared_row.append(int(python_value))
                else:
                    prepared_row.append(python_value)

            records.append(tuple(prepared_row))

        return records

    def _get_value_columns(self, df: pd.DataFrame) -> list[str]:
        return [column for column in df.columns if column != "date"]

    def _build_column_defs(self, table_name: str, value_columns: list[str]) -> list[sql.Composed | sql.SQL]:
        value_sql_type = self._validate_table_name(table_name)

        column_defs: list[sql.Composed | sql.SQL] = [
            sql.SQL("{} DATE NOT NULL").format(sql.Identifier("date"))
        ]
        for column in value_columns:
            column_defs.append(
                sql.SQL("{} {}").format(sql.Identifier(column), sql.SQL(value_sql_type))
            )
        column_defs.append(sql.SQL("PRIMARY KEY (date)"))
        return column_defs

    def _create_table_if_not_exists(self, cur, table_name: str, value_columns: list[str]) -> None:
        create_sql = sql.SQL(
            "CREATE TABLE IF NOT EXISTS {table} ({cols})"
        ).format(
            table=sql.Identifier(table_name),
            cols=sql.SQL(", ").join(self._build_column_defs(table_name, value_columns)),
        )
        cur.execute(create_sql)

    def _ensure_table_columns(self, cur, table_name: str, value_columns: list[str]) -> None:
        value_sql_type = self._validate_table_name(table_name)
        for column in value_columns:
            alter_sql = sql.SQL(
                "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {column_type}"
            ).format(
                table=sql.Identifier(table_name),
                column=sql.Identifier(column),
                column_type=sql.SQL(value_sql_type),
            )
            cur.execute(alter_sql)

    def get_latest_date(self, table_name: str) -> Optional[date]:
        """
        Return max(date) currently stored in the property table.
        Useful for later incremental extract logic.
        """
        self._validate_table_name(table_name)

        query = sql.SQL("SELECT MAX(date) FROM {table}").format(
            table=sql.Identifier(table_name)
        )
        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    try:
                        cur.execute(query)
                    except psycopg2.errors.UndefinedTable:
                        conn.rollback()
                        logger.info("Table %s does not exist yet. No latest date available.", table_name)
                        return None
                    result = cur.fetchone()
                    latest_date = result[0] if result else None
                    logger.info("Latest DB date for %s = %s", table_name, latest_date)
                    return latest_date
        except Exception as exc:
            logger.exception("Failed to read latest date for table=%s", table_name)
            raise ValueError(f"Failed to read latest date for {table_name}: {exc}") from exc

    def upload_yahoo_property_tables(
        self,
        property_tables: dict[str, pd.DataFrame],
    ) -> dict[str, int]:
        """
        Full refresh load for the shared property tables.

        Drops and recreates each property table from the provided dataframe.
        Returns the inserted row count per table.
        """
        validated_tables = self._validate_property_tables(property_tables)
        row_counts: dict[str, int] = {}

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    for table_name, original_df in validated_tables.items():
                        df = self._validate_input_df(table_name, original_df)
                        records = self._prepare_records(table_name, df)
                        value_columns = self._get_value_columns(df)
                        insert_columns = ["date"] + value_columns

                        logger.info("Starting full refresh load for table=%s rows=%s", table_name, len(df))

                        drop_sql = sql.SQL("DROP TABLE IF EXISTS {table}").format(
                            table=sql.Identifier(table_name)
                        )
                        create_sql = sql.SQL(
                            "CREATE TABLE {table} ({cols})"
                        ).format(
                            table=sql.Identifier(table_name),
                            cols=sql.SQL(", ").join(self._build_column_defs(table_name, value_columns)),
                        )
                        insert_sql = sql.SQL(
                            "INSERT INTO {table} ({cols}) VALUES %s"
                        ).format(
                            table=sql.Identifier(table_name),
                            cols=sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
                        )

                        cur.execute(drop_sql)
                        cur.execute(create_sql)
                        if records:
                            execute_values(cur, insert_sql.as_string(cur), records, page_size=1000)

                        row_counts[table_name] = len(records)
                        logger.info(
                            "Full refresh load finished for table=%s rows=%s",
                            table_name,
                            len(records),
                        )

                    conn.commit()

        except Exception as exc:
            logger.exception("Failed full refresh load for Yahoo property tables.")
            raise ValueError(f"Failed full refresh load for Yahoo property tables: {exc}") from exc

        return row_counts

    def merge_yahoo_property_tables(
        self,
        property_tables: dict[str, pd.DataFrame],
    ) -> dict[str, int]:
        """
        Non-destructive merge load for the shared property tables.

        - Does not drop the tables
        - Creates each table if it does not exist
        - Adds missing ticker columns when new tickers appear
        - UPSERTs rows by date

        Returns the attempted row count per table.
        """
        validated_tables = self._validate_property_tables(property_tables)
        row_counts: dict[str, int] = {}

        try:
            with psycopg2.connect(**self.db_config) as conn:
                with conn.cursor() as cur:
                    for table_name, original_df in validated_tables.items():
                        df = self._validate_input_df(table_name, original_df)
                        records = self._prepare_records(table_name, df)
                        value_columns = self._get_value_columns(df)

                        self._create_table_if_not_exists(cur, table_name, value_columns)
                        self._ensure_table_columns(cur, table_name, value_columns)

                        if records:
                            insert_columns = ["date"] + value_columns
                            update_assignments = sql.SQL(", ").join(
                                sql.SQL("{column} = EXCLUDED.{column}").format(
                                    column=sql.Identifier(column)
                                )
                                for column in value_columns
                            )

                            upsert_sql = sql.SQL(
                                """
                                INSERT INTO {table} ({cols})
                                VALUES %s
                                ON CONFLICT (date)
                                DO UPDATE SET {assignments}
                                """
                            ).format(
                                table=sql.Identifier(table_name),
                                cols=sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
                                assignments=update_assignments,
                            )

                            execute_values(cur, upsert_sql.as_string(cur), records, page_size=1000)

                        row_counts[table_name] = len(records)
                        logger.info(
                            "Merge UPSERT finished for table=%s rows=%s",
                            table_name,
                            len(records),
                        )

                    conn.commit()

        except Exception as exc:
            logger.exception("Failed merge UPSERT for Yahoo property tables.")
            raise ValueError(f"Failed merge load for Yahoo property tables: {exc}") from exc

        return row_counts

    def daily_update_yahoo_property_tables(
        self,
        property_tables: dict[str, pd.DataFrame],
    ) -> dict[str, int]:
        """
        Backward-compatible alias for merge_yahoo_property_tables().
        """
        return self.merge_yahoo_property_tables(property_tables)
