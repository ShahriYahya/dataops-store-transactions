

from __future__ import annotations

import io
import logging
import os
import sys

import pandas as pd

log = logging.getLogger("clean_transactions")

RAW_COLUMNS = [
    "STORE_ID",
    "STORE_LOCATION",
    "PRODUCT_CATEGORY",
    "PRODUCT_ID",
    "MRP",
    "CP",
    "DISCOUNT",
    "SP",
    "Date",
]
MONEY_COLUMNS = ["mrp", "cp", "discount", "sp"]
TARGET_COLUMNS = [
    "store_id",
    "store_location",
    "product_category",
    "product_id",
    "mrp",
    "cp",
    "discount",
    "sp",
    "transaction_date",
]

BUSINESS_KEY = ["store_id", "product_id", "transaction_date"]

STORE_ID_PATTERN = r"[A-Z]{2}\d{4}"
PRODUCT_ID_PATTERN = r"\d{8}[A-Z]?"
PRICE_TOLERANCE = 0.011


# --------------------------------------------------------------------------------------
# Cleaning
# --------------------------------------------------------------------------------------
def _blank_to_na(series: pd.Series) -> pd.Series:
    """Strip spaces and turn empty strings and common null markers into NA."""
    cleaned = series.astype("string").str.strip()
    return cleaned.mask(cleaned.str.lower().isin(["", "nan", "null", "none", "n/a", "na"]))


def _to_money(series: pd.Series) -> pd.Series:
    """Convert '$1,234.50' style text to a float. Invalid or negative values become NA."""
    text = series.str.replace(r"[^0-9.\-]", "", regex=True)
    values = pd.to_numeric(text, errors="coerce")
    return values.mask(values < 0)


def _fill_from_group_mode(df: pd.DataFrame, target: str, group: str) -> pd.Series:
    """Fill NA values of `target` with the most frequent value of the same `group`."""
    modes = (
        df.dropna(subset=[target, group])
        .groupby(group)[target]
        .agg(lambda values: values.mode().iat[0])
    )
    # map() can return another string type (pyarrow); fillna needs the same type.
    fill_values = df[group].map(modes).astype(df[target].dtype)
    return df[target].fillna(fill_values)


def clean_transactions(raw: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Return the cleaned data and a report with the number of rows each rule removed.

    Rules:
    1. Text columns: strip spaces, empty strings and null markers become NA.
    2. STORE_ID and PRODUCT_ID: upper case, only letters and digits, must match the pattern.
    3. STORE_LOCATION: only letters and spaces, title case ("New York(" -> "New York").
       A missing location is filled from the other rows of the same store.
    4. PRODUCT_CATEGORY: title case. A missing category is filled from the other rows of
       the same product, otherwise "Unknown".
    5. MRP, CP, DISCOUNT, SP: remove "$" and "," and convert to numbers. A missing value of
       MRP, DISCOUNT or SP is calculated from the other two (SP = MRP - DISCOUNT).
    6. Date: parsed to a date. Rows with an invalid date are removed.
    7. Rows that still miss a required value, or whose prices are not consistent, are removed.
    8. Exact duplicates are removed, then duplicates on (store_id, product_id, transaction_date).
    """
    missing = [column for column in RAW_COLUMNS if column not in raw.columns]
    if missing:
        raise ValueError(f"Input file misses columns: {missing}")

    report: dict[str, int] = {"rows_read": len(raw)}
    df = raw[RAW_COLUMNS].copy()
    df.columns = [*TARGET_COLUMNS[:-1], "transaction_date"]

    for column in df.columns:
        df[column] = _blank_to_na(df[column])

    # 2. Identifiers
    for column, pattern in (("store_id", STORE_ID_PATTERN), ("product_id", PRODUCT_ID_PATTERN)):
        df[column] = df[column].str.upper().str.replace(r"[^A-Z0-9]", "", regex=True)
        df[column] = df[column].where(df[column].str.fullmatch(pattern, na=False))

    # 3. Store location
    location = df["store_location"].str.replace(r"[^A-Za-z ]", "", regex=True)
    location = location.str.replace(r"\s+", " ", regex=True).str.strip().str.title()
    df["store_location"] = location.mask(location == "")
    df["store_location"] = _fill_from_group_mode(df, "store_location", "store_id")

    # 4. Product category
    category = df["product_category"].str.replace(r"[^A-Za-z &]", "", regex=True)
    category = category.str.strip().str.title()
    df["product_category"] = category.mask(category == "")
    df["product_category"] = _fill_from_group_mode(df, "product_category", "product_id")
    df["product_category"] = df["product_category"].fillna("Unknown")

    # 5. Prices
    for column in MONEY_COLUMNS:
        df[column] = _to_money(df[column])
    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    df["mrp"] = df["mrp"].fillna(df["sp"] + df["discount"])
    df["discount"] = df["discount"].fillna(df["mrp"] - df["sp"])
    for column in MONEY_COLUMNS:
        df[column] = df[column].round(2)

    # 6. Date
    df["transaction_date"] = pd.to_datetime(
        df["transaction_date"], errors="coerce", format="mixed"
    ).dt.date

    # 7. Required values and price rules
    before = len(df)
    df = df.dropna(subset=TARGET_COLUMNS)
    report["rows_removed_missing_values"] = before - len(df)

    before = len(df)
    valid_prices = (
        (df["mrp"] > 0)
        & (df["discount"] <= df["mrp"])
        & (df["cp"] <= df["mrp"])
        & ((df["sp"] - (df["mrp"] - df["discount"])).abs() <= PRICE_TOLERANCE)
    )
    df = df[valid_prices]
    report["rows_removed_invalid_prices"] = before - len(df)

    # 8. Duplicates
    before = len(df)
    df = df.drop_duplicates()
    report["rows_removed_exact_duplicates"] = before - len(df)

    before = len(df)
    df = df.drop_duplicates(subset=BUSINESS_KEY, keep="last")
    report["rows_removed_duplicate_keys"] = before - len(df)

    df = df.sort_values(BUSINESS_KEY).reset_index(drop=True)
    for column in ["store_id", "store_location", "product_category", "product_id"]:
        df[column] = df[column].astype(str)
    for column in MONEY_COLUMNS:
        df[column] = df[column].astype(float)

    report["rows_written"] = len(df)
    return df[TARGET_COLUMNS], report


# --------------------------------------------------------------------------------------
# Input and output
# --------------------------------------------------------------------------------------
def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set")
    return value


def read_raw_from_s3() -> pd.DataFrame:
    import boto3

    bucket = os.environ.get("SOURCE_BUCKET", "dataops-bronze")
    key = os.environ.get("SOURCE_KEY", "raw/dirty_store_transactions.csv")
    client = boto3.client(
        "s3",
        endpoint_url=_required_env("S3_ENDPOINT_URL"),
        aws_access_key_id=_required_env("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=_required_env("AWS_SECRET_ACCESS_KEY"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    log.info("Reading s3://%s/%s", bucket, key)
    body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    # Read everything as text: the cleaning rules decide the types.
    return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False)


def _create_table_sql(schema: str, table: str) -> str:
    return f"""
        CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (
            store_id          VARCHAR(10)   NOT NULL,
            store_location    VARCHAR(100)  NOT NULL,
            product_category  VARCHAR(100)  NOT NULL,
            product_id        VARCHAR(20)   NOT NULL,
            mrp               NUMERIC(12,2) NOT NULL,
            cp                NUMERIC(12,2) NOT NULL,
            discount          NUMERIC(12,2) NOT NULL,
            sp                NUMERIC(12,2) NOT NULL,
            transaction_date  DATE          NOT NULL,
            loaded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
            PRIMARY KEY (store_id, product_id, transaction_date)
        )
    """


def full_load_to_postgres(df: pd.DataFrame) -> None:
    """Replace the content of the target table in one transaction.

    TRUNCATE and INSERT run in the same transaction, so readers see the old rows until
    the new rows are committed. The table, its grants and views are kept.
    """
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import URL

    schema = os.environ.get("TARGET_SCHEMA", "public")
    table = os.environ.get("TARGET_TABLE", "clean_data_transactions")
    url = URL.create(
        "postgresql+psycopg2",
        username=_required_env("PG_USER"),
        password=_required_env("PG_PASSWORD"),
        host=_required_env("PG_HOST"),
        port=int(os.environ.get("PG_PORT", "5432")),
        database=os.environ.get("PG_DB", "traindb"),
    )
    engine = create_engine(url)
    with engine.begin() as connection:
        connection.execute(text(_create_table_sql(schema, table)))
        connection.execute(text(f'TRUNCATE TABLE "{schema}"."{table}"'))
        df.to_sql(
            table,
            connection,
            schema=schema,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000,
        )
    log.info("Loaded %d rows into %s.%s", len(df), schema, table)


def main() -> int:
    # stdout: SSHOperator shows stderr lines as warnings in the Airflow task log.
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    raw = read_raw_from_s3()
    clean, report = clean_transactions(raw)
    for name, value in report.items():
        log.info("%s: %d", name, value)
    if clean.empty:
        log.error("No valid rows after cleaning; the target table is not changed")
        return 1
    full_load_to_postgres(clean)
    return 0


if __name__ == "__main__":
    sys.exit(main())
