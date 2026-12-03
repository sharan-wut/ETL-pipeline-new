"""
NYC 311 ETL Pipeline
====================
Look up NYC 311 service requests through the official NYC API Portal, clean the
results with Pandas, load them into PostgreSQL, and create three simple
visualizations.

The official NYC 311 Public API does not provide a bulk complaint listing. It
only looks up service request numbers that you already know. Put those numbers
in data/sr_numbers.txt and run:
    python main.py

API key setup:
    NYC_311_API_KEY=your_primary_subscription_key
"""

import json
import os
import re
import sys
import time
from pathlib import Path
from urllib.parse import quote_plus

import matplotlib

# "Agg" lets Matplotlib create image files without opening a desktop window.
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------------
# Project paths and configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

DATA_DIR = BASE_DIR / "data"
VISUALIZATION_DIR = BASE_DIR / "visualizations"
RAW_DATA_PATH = DATA_DIR / "raw_data.json"
CLEANED_DATA_PATH = DATA_DIR / "cleaned_data.csv"

API_BASE_URL = os.getenv(
    "NYC311_API_BASE_URL", "https://api.nyc.gov/public/api"
).rstrip("/")
NYC_311_API_KEY = os.getenv("NYC_311_API_KEY", "").strip()

SR_NUMBERS_FILE = Path(
    os.getenv("SR_NUMBERS_FILE", str(DATA_DIR / "sr_numbers.txt"))
)
if not SR_NUMBERS_FILE.is_absolute():
    SR_NUMBERS_FILE = BASE_DIR / SR_NUMBERS_FILE

SR_BATCH_SIZE = int(os.getenv("SR_BATCH_SIZE", "20"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "nyc311")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")

# These are the only columns needed by the database and visualizations.
REQUIRED_API_COLUMNS = [
    "unique_key",
    "complaint_type",
    "borough",
    "agency",
    "agency_name",
    "created_date",
    "closed_date",
    "status",
]

# The official API returns numeric status codes. These labels come from the
# GetServiceRequestList documentation on api-portal.nyc.gov.
STATUS_LABELS = {
    "614110001": "Open",
    "614110002": "In Progress",
    "614110000": "Cancelled",
    "614110003": "Closed",
}
CLOSED_STATUS_CODE = "614110003"

VALID_BOROUGHS = {"BROOKLYN", "QUEENS", "BRONX", "MANHATTAN", "STATEN ISLAND"}


# ---------------------------------------------------------------------------
# 1. Extraction
# ---------------------------------------------------------------------------
def load_sr_numbers():
    """Read, validate, and deduplicate service request numbers from a text file."""

    print(f"Reading service request numbers from {SR_NUMBERS_FILE}")

    if not SR_NUMBERS_FILE.exists():
        raise RuntimeError(
            f"Input file not found: {SR_NUMBERS_FILE}. Create it and put one "
            "311 service request number per line, for example: 311-17323508"
        )

    numbers = []

    for line_number, line in enumerate(
        SR_NUMBERS_FILE.read_text(encoding="utf-8").splitlines(), start=1
    ):
        value = line.strip().upper()

        if not value or value.startswith("#"):
            continue

        if not re.fullmatch(r"311-\d+", value):
            raise RuntimeError(
                f"Invalid service request number on line {line_number}: "
                f"{value!r}. Expected format 311-XXXXXXXX."
            )

        numbers.append(value)

    if not numbers:
        raise RuntimeError(
            f"No service request numbers found in {SR_NUMBERS_FILE}."
        )

    unique_numbers = list(dict.fromkeys(numbers))
    duplicates_removed = len(numbers) - len(unique_numbers)

    print(
        f"Loaded {len(unique_numbers)} unique service request number(s)"
        + (
            f" ({duplicates_removed} duplicate(s) removed)."
            if duplicates_removed
            else "."
        )
    )

    return unique_numbers


def _chunks(items, size):
    """Yield consecutive chunks from a list."""

    for start in range(0, len(items), size):
        yield items[start : start + size]


def _post_service_request_batch(batch):
    """Send one GetServiceRequestList request with basic retry handling."""

    headers = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Ocp-Apim-Subscription-Key": NYC_311_API_KEY,
    }
    payload = {"SRNumbers": batch}
    endpoint = f"{API_BASE_URL}/GetServiceRequestList"

    for attempt in range(3):
        try:
            response = requests.post(
                endpoint,
                headers=headers,
                json=payload,
                timeout=REQUEST_TIMEOUT,
            )
        except requests.exceptions.RequestException as error:
            raise RuntimeError(
                f"Could not connect to the NYC 311 API: {error}"
            ) from error

        if response.status_code == 401:
            raise RuntimeError(
                "NYC 311 API authentication failed. Check NYC_311_API_KEY in "
                ".env. Use the primary subscription key from the NYC 311 "
                "Public Developers subscription."
            )

        if response.status_code == 403:
            raise RuntimeError(
                "NYC 311 API access was denied. Check that your key is "
                "subscribed to the NYC 311 Public Developers product."
            )

        # The API may ask us to slow down. Honor a short Retry-After value.
        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After", "")
            try:
                wait_seconds = min(max(int(retry_after), 1), 10)
            except ValueError:
                wait_seconds = 2 * (attempt + 1)

            print(
                f"Rate limited by the API. Waiting {wait_seconds} "
                f"second(s) before retrying..."
            )
            time.sleep(wait_seconds)
            continue

        # A temporary gateway/server error is worth one or two retries.
        if response.status_code in (502, 503, 504):
            wait_seconds = 2**attempt
            print(
                f"API returned HTTP {response.status_code}. Retrying in "
                f"{wait_seconds} second(s)..."
            )
            time.sleep(wait_seconds)
            continue

        if response.status_code == 404:
            return response

        if response.status_code >= 400:
            print(f"Response preview: {response.text[:500]}")
            raise RuntimeError(
                f"NYC 311 API returned HTTP {response.status_code}."
            )

        return response

    raise RuntimeError("NYC 311 API request failed after retries.")


def extract_data(sr_numbers=None):
    """Look up service requests and save the raw API response as JSON."""

    print("\n[1/4] Extracting data from the official NYC 311 API...")

    if not NYC_311_API_KEY:
        raise RuntimeError(
            "NYC_311_API_KEY is not set. Create a .env file and add your "
            "primary key from the NYC 311 Public Developers subscription."
        )

    if sr_numbers is None:
        sr_numbers = load_sr_numbers()

    print(f"Endpoint: {API_BASE_URL}/GetServiceRequestList")
    print(
        f"Looking up {len(sr_numbers)} service request number(s) in batches "
        f"of {SR_BATCH_SIZE}."
    )

    all_records = []
    not_found = []

    for batch_number, batch in enumerate(
        _chunks(sr_numbers, SR_BATCH_SIZE), start=1
    ):
        print(
            f"Fetching batch {batch_number} "
            f"({len(batch)} service request number(s))..."
        )
        response = _post_service_request_batch(batch)

        # If none of the numbers in a batch exist, the API returns 404.
        if response.status_code == 404:
            print("  No matching service requests found in this batch.")
            not_found.extend(batch)
            continue

        try:
            payload = response.json()
        except ValueError as error:
            raise RuntimeError(
                "The API did not return valid JSON."
            ) from error

        if not isinstance(payload, dict) or not isinstance(
            payload.get("SRResponses"), list
        ):
            raise RuntimeError(
                "Unexpected API response format. Expected an object with an "
                "SRResponses list."
            )

        batch_records = payload["SRResponses"]
        all_records.extend(batch_records)

        returned_numbers = {
            str(record.get("SRNumber", "")).strip().upper()
            for record in batch_records
            if isinstance(record, dict)
        }
        missing_numbers = [
            number for number in batch if number.upper() not in returned_numbers
        ]
        not_found.extend(missing_numbers)

        print(
            f"  Received {len(batch_records)} record(s); "
            f"{len(missing_numbers)} not found."
        )

        # Be polite between batches. The API does not document a batch limit.
        if batch_number * SR_BATCH_SIZE < len(sr_numbers):
            time.sleep(0.25)

    if not all_records:
        raise RuntimeError(
            "None of the supplied service request numbers were found by the "
            "NYC 311 API."
        )

    not_found = list(dict.fromkeys(not_found))
    raw_payload = {
        "requested_sr_numbers": sr_numbers,
        "not_found": not_found,
        "SRResponses": all_records,
    }

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RAW_DATA_PATH.write_text(
        json.dumps(raw_payload, indent=2), encoding="utf-8"
    )

    if not_found:
        print(f"Warning: {len(not_found)} number(s) were not found:")
        for number in not_found:
            print(f"  - {number}")

    print(
        f"Saved {len(all_records)} raw service request record(s) to "
        f"{RAW_DATA_PATH}"
    )
    return pd.DataFrame(all_records)


# ---------------------------------------------------------------------------
# 2. Transformation and cleaning
# ---------------------------------------------------------------------------
def _make_agency_id(agency_name):
    """Create a stable, readable agency ID from the API's full agency name."""

    value = str(agency_name or "").strip().upper()
    if not value:
        return "UNKNOWN"

    slug = re.sub(r"[^A-Z0-9]+", "_", value).strip("_")
    return slug or "UNKNOWN"


def _address_field(record, field_name):
    """Read a field from the API's Address object, which may be a dict or list."""

    address = record.get("Address")

    if isinstance(address, dict):
        return address.get(field_name)

    if isinstance(address, list):
        for item in address:
            if isinstance(item, dict) and item.get(field_name):
                return item.get(field_name)

    return None


def transform_data(raw_data):
    """Clean, validate, and enrich the extracted DataFrame."""

    print("\n[2/4] Transforming and cleaning data...")

    if raw_data.empty:
        raise RuntimeError("No raw service request records were extracted.")

    total_extracted = len(raw_data)

    # Map the official API response fields to the project's existing schema.
    # The API has no documented close-date field. For requests whose status is
    # Closed, ResolutionActionUpdatedDate is used as an approximate close date.
    mapped_records = []

    for record in raw_data.to_dict(orient="records"):
        status_code = str(record.get("Status", "")).strip()
        status = STATUS_LABELS.get(status_code, "Unknown")
        resolution_updated = record.get("ResolutionActionUpdatedDate")
        closed_date = (
            resolution_updated
            if status_code == CLOSED_STATUS_CODE
            else None
        )

        mapped_records.append(
            {
                "unique_key": record.get("SRNumber"),
                "complaint_type": record.get("Problem"),
                "borough": _address_field(record, "Borough"),
                "agency": _make_agency_id(record.get("Agency")),
                "agency_name": record.get("Agency"),
                "created_date": record.get("DateTimeSubmitted"),
                "closed_date": closed_date,
                "status": status,
            }
        )

    cleaned_data = pd.DataFrame(mapped_records)

    # Make sure every expected column exists before cleaning it.
    for column in REQUIRED_API_COLUMNS:
        if column not in cleaned_data.columns:
            cleaned_data[column] = pd.NA

    text_columns = [
        "unique_key",
        "complaint_type",
        "borough",
        "agency",
        "agency_name",
        "status",
    ]

    # Trim extra spaces and collapse repeated internal spaces so values such as
    # "  Noise -  Residential " and "Noise - Residential" are treated as one.
    for column in text_columns:
        cleaned_data[column] = cleaned_data[column].astype("string").str.strip()
        cleaned_data[column] = cleaned_data[column].str.replace(
            r"\s+", " ", regex=True
        )

    # An empty string is a missing value, not a useful category.
    cleaned_data[text_columns] = cleaned_data[text_columns].mask(
        cleaned_data[text_columns] == "", pd.NA
    )

    # unique_key identifies one complaint. Without it the record cannot be
    # safely inserted or matched on a later pipeline run.
    missing_unique_key = int(cleaned_data["unique_key"].isna().sum())
    cleaned_data = cleaned_data[cleaned_data["unique_key"].notna()].copy()

    # The API can return the same complaint more than once when a dataset is
    # updated while pages are being fetched.
    before_duplicates = len(cleaned_data)
    cleaned_data = cleaned_data.drop_duplicates(
        subset=["unique_key"], keep="first"
    ).copy()
    duplicates_removed = before_duplicates - len(cleaned_data)
    cleaned_data = cleaned_data.reset_index(drop=True)

    # Count missing text values before filling them, so the cleaning report
    # shows how much missing data was handled.
    missing_complaint_type = int(cleaned_data["complaint_type"].isna().sum())
    missing_borough = int(cleaned_data["borough"].isna().sum())
    missing_agency = int(cleaned_data["agency"].isna().sum())
    missing_agency_name = int(cleaned_data["agency_name"].isna().sum())
    missing_status = int(cleaned_data["status"].isna().sum())

    missing_values_handled = (
        missing_unique_key
        + missing_complaint_type
        + missing_borough
        + missing_agency
        + missing_agency_name
        + missing_status
    )

    # Keep useful records instead of deleting them when a descriptive field is
    # missing. "Unknown" makes the gap visible in the analysis.
    cleaned_data["complaint_type"] = cleaned_data["complaint_type"].fillna(
        "Unknown"
    )

    cleaned_data["borough"] = cleaned_data["borough"].str.upper().fillna(
        "Unknown"
    )
    # Keep only the five real NYC boroughs plus Unknown. "Unspecified" and any
    # unexpected value become Unknown, but the complaint itself is retained.
    cleaned_data.loc[
        ~cleaned_data["borough"].isin(VALID_BOROUGHS), "borough"
    ] = "UNKNOWN"

    cleaned_data["agency_id"] = cleaned_data["agency"].str.upper().fillna(
        "UNKNOWN"
    )
    cleaned_data["agency_name"] = cleaned_data["agency_name"].fillna(
        "Unknown Agency"
    )
    cleaned_data["status"] = cleaned_data["status"].fillna("Unknown")

    # Remember which records originally had a closed date. This lets us
    # distinguish an open complaint (no closed date is normal) from a closed
    # date that exists but cannot be parsed.
    raw_closed_text = cleaned_data["closed_date"].astype("string").str.strip()
    raw_closed_present = raw_closed_text.notna() & (raw_closed_text != "")
    raw_closed_present = raw_closed_present.fillna(False)

    # errors="coerce" turns unparseable date values into NaT (missing dates)
    # instead of crashing the whole pipeline.
    cleaned_data["created_date"] = pd.to_datetime(
        cleaned_data["created_date"], errors="coerce"
    )
    cleaned_data["closed_date"] = pd.to_datetime(
        cleaned_data["closed_date"], errors="coerce"
    )

    invalid_created_date = cleaned_data["created_date"].isna()
    invalid_closed_format = raw_closed_present & cleaned_data["closed_date"].isna()
    closed_before_created = (
        cleaned_data["closed_date"].notna()
        & cleaned_data["created_date"].notna()
        & (cleaned_data["closed_date"] < cleaned_data["created_date"])
    )

    # A record is invalid if it has no usable created date, a closed date that
    # cannot be parsed, or a closed date that happens before its creation.
    invalid_mask = (
        invalid_created_date | invalid_closed_format | closed_before_created
    )
    invalid_records_count = int(invalid_mask.sum())

    invalid_created_date_count = int(invalid_created_date.sum())
    invalid_closed_format_count = int(invalid_closed_format.sum())
    closed_before_created_count = int(closed_before_created.sum())

    # Keep validation understandable by separating valid and invalid records
    # in memory before saving only the valid dataset.
    valid_data = cleaned_data[~invalid_mask].copy()

    # Resolution time is a derived business measure. Open complaints have no
    # closed date, so their resolution time stays missing instead of being
    # invented.
    valid_data["resolution_hours"] = (
        valid_data["closed_date"] - valid_data["created_date"]
    ).dt.total_seconds() / 3600
    valid_data["resolution_hours"] = valid_data["resolution_hours"].round(2)
    valid_data["resolution_hours"] = valid_data["resolution_hours"].where(
        valid_data["closed_date"].notna()
    )

    # agency_name is kept in the cleaned file as a lookup value for the
    # agencies table. The complaints table itself uses only the columns below.
    final_columns = [
        "unique_key",
        "complaint_type",
        "borough",
        "agency_id",
        "agency_name",
        "created_date",
        "closed_date",
        "resolution_hours",
        "status",
    ]
    cleaned_data = valid_data[final_columns].copy()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cleaned_data.to_csv(
        CLEANED_DATA_PATH,
        index=False,
        date_format="%Y-%m-%d %H:%M:%S",
    )

    requests_without_close_date = int(cleaned_data["closed_date"].isna().sum())
    filled_text_values = missing_values_handled - missing_unique_key

    print("\n===== CLEANING REPORT =====")
    print(f"Records extracted: {total_extracted}")
    print(f"Duplicates removed: {duplicates_removed}")
    print(f"Invalid records removed: {invalid_records_count}")
    print(f"Missing values handled: {missing_values_handled}")
    print(f"Records remaining after cleaning: {len(cleaned_data)}")
    print("\nDetails:")
    print(f"  - Missing unique_key rows dropped: {missing_unique_key}")
    print(f"  - Missing text values filled: {filled_text_values}")
    print(f"  - Missing/invalid created_date: {invalid_created_date_count}")
    print(f"  - Invalid closed_date format: {invalid_closed_format_count}")
    print(
        "  - closed_date before created_date: "
        f"{closed_before_created_count}"
    )
    print(
        "  - Requests with no closed_date (not marked Closed): "
        f"{requests_without_close_date}"
    )
    print(f"Saved cleaned data to {CLEANED_DATA_PATH}")

    return cleaned_data


# ---------------------------------------------------------------------------
# 3. Loading into PostgreSQL
# ---------------------------------------------------------------------------
def load_data(cleaned_data):
    """Create the relational tables and load the cleaned data into PostgreSQL."""

    print("\n[3/4] Loading data into PostgreSQL...")

    if cleaned_data.empty:
        raise RuntimeError("The cleaned dataset is empty, so nothing can be loaded.")

    # quote_plus makes passwords containing @, :, /, or other URL characters
    # safe to place inside the SQLAlchemy connection URL.
    database_url = (
        f"postgresql+psycopg2://{quote_plus(DB_USER)}:"
        f"{quote_plus(DB_PASSWORD)}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )

    try:
        engine = create_engine(database_url, pool_pre_ping=True)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except Exception as error:
        raise RuntimeError(
            "Could not connect to PostgreSQL. Check that PostgreSQL is running "
            "and that DB_HOST, DB_PORT, DB_NAME, DB_USER, and DB_PASSWORD in "
            ".env are correct."
        ) from error

    print(f"Connected to database '{DB_NAME}' on {DB_HOST}:{DB_PORT}.")

    # The agencies table must exist before complaints because complaints
    # contains a foreign key that points to agencies.
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS agencies (
                    agency_id TEXT PRIMARY KEY,
                    agency_name TEXT NOT NULL
                );
                """
            )
        )
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS complaints (
                    unique_key TEXT PRIMARY KEY,
                    complaint_type TEXT NOT NULL,
                    borough TEXT NOT NULL,
                    agency_id TEXT NOT NULL REFERENCES agencies(agency_id),
                    created_date TIMESTAMP NOT NULL,
                    closed_date TIMESTAMP,
                    resolution_hours NUMERIC(12, 2),
                    status TEXT NOT NULL
                );
                """
            )
        )
        connection.execute(
            text(
                "ALTER TABLE complaints "
                "ADD COLUMN IF NOT EXISTS status TEXT;"
            )
        )
        connection.execute(
            text(
                "CREATE INDEX IF NOT EXISTS idx_complaints_agency_id "
                "ON complaints (agency_id);"
            )
        )
        connection.execute(
            text(
                "CREATE INDEX IF NOT EXISTS idx_complaints_borough "
                "ON complaints (borough);"
            )
        )
        connection.execute(
            text(
                "CREATE INDEX IF NOT EXISTS idx_complaints_created_date "
                "ON complaints (created_date);"
            )
        )
        connection.execute(
            text(
                "CREATE INDEX IF NOT EXISTS idx_complaints_status "
                "ON complaints (status);"
            )
        )

    # One agency can have many complaints, so store each agency only once.
    agencies_data = (
        cleaned_data[["agency_id", "agency_name"]]
        .dropna(subset=["agency_id"])
        .drop_duplicates(subset=["agency_id"], keep="first")
        .sort_values("agency_id")
        .reset_index(drop=True)
    )

    complaints_data = cleaned_data[
        [
            "unique_key",
            "complaint_type",
            "borough",
            "agency_id",
            "created_date",
            "closed_date",
            "resolution_hours",
            "status",
        ]
    ].copy()

    # These fields are required by the complaints table. The transform step
    # already handles them, but this keeps the load step safe if it is called
    # with a manually edited DataFrame.
    complaints_data = complaints_data.dropna(
        subset=[
            "unique_key",
            "complaint_type",
            "borough",
            "agency_id",
            "created_date",
            "status",
        ]
    ).copy()

    with engine.connect() as connection:
        agencies_before = int(
            connection.execute(text("SELECT COUNT(*) FROM agencies")).scalar() or 0
        )
        complaints_before = int(
            connection.execute(text("SELECT COUNT(*) FROM complaints")).scalar() or 0
        )

    # Pandas to_sql writes the DataFrames into staging tables. The final tables
    # are then filled with INSERT ... ON CONFLICT so repeated pipeline runs do
    # not create duplicate agencies or complaints.
    agencies_data.to_sql(
        "agencies_staging",
        engine,
        if_exists="replace",
        index=False,
        chunksize=1000,
    )
    complaints_data.to_sql(
        "complaints_staging",
        engine,
        if_exists="replace",
        index=False,
        chunksize=1000,
    )

    with engine.begin() as connection:
        connection.execute(
            text(
                """
                INSERT INTO agencies (agency_id, agency_name)
                SELECT agency_id, agency_name
                FROM agencies_staging
                ON CONFLICT (agency_id) DO NOTHING;
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO complaints (
                    unique_key,
                    complaint_type,
                    borough,
                    agency_id,
                    created_date,
                    closed_date,
                    resolution_hours,
                    status
                )
                SELECT
                    unique_key,
                    complaint_type,
                    borough,
                    agency_id,
                    created_date,
                    closed_date,
                    resolution_hours,
                    status
                FROM complaints_staging
                ON CONFLICT (unique_key) DO NOTHING;
                """
            )
        )
        connection.execute(text("DROP TABLE IF EXISTS complaints_staging;"))
        connection.execute(text("DROP TABLE IF EXISTS agencies_staging;"))

    with engine.connect() as connection:
        agencies_after = int(
            connection.execute(text("SELECT COUNT(*) FROM agencies")).scalar() or 0
        )
        complaints_after = int(
            connection.execute(text("SELECT COUNT(*) FROM complaints")).scalar() or 0
        )

    load_summary = {
        "agencies_inserted": agencies_after - agencies_before,
        "agencies_total": agencies_after,
        "complaints_inserted": complaints_after - complaints_before,
        "complaints_total": complaints_after,
    }

    print(f"Agencies inserted: {load_summary['agencies_inserted']}")
    print(f"Complaints inserted: {load_summary['complaints_inserted']}")
    print(f"Agencies total in database: {load_summary['agencies_total']}")
    print(f"Complaints total in database: {load_summary['complaints_total']}")

    return load_summary


# ---------------------------------------------------------------------------
# 4. Visualizations
# ---------------------------------------------------------------------------
def visualize_data(cleaned_data):
    """Create the three required Matplotlib charts."""

    print("\n[4/4] Creating visualizations...")

    VISUALIZATION_DIR.mkdir(parents=True, exist_ok=True)
    chart_paths = []

    # Chart 1: the 10 complaint types with the highest number of records.
    top_complaints = (
        cleaned_data["complaint_type"].value_counts().head(10).sort_values()
    )
    figure, axis = plt.subplots(figsize=(12, 6))
    top_complaints.plot(kind="barh", ax=axis, color="#2563eb")
    axis.set_title("Top 10 Complaint Types")
    axis.set_xlabel("Number of Complaints")
    axis.set_ylabel("Complaint Type")
    axis.bar_label(axis.containers[0], padding=3)
    figure.tight_layout()
    top_chart_path = VISUALIZATION_DIR / "top_10_complaint_types.png"
    figure.savefig(top_chart_path, dpi=150)
    plt.close(figure)
    chart_paths.append(top_chart_path)
    print(f"Saved {top_chart_path.name}")

    # Chart 2: total complaints in each borough.
    borough_counts = cleaned_data["borough"].value_counts()
    figure, axis = plt.subplots(figsize=(10, 6))
    borough_counts.plot(kind="bar", ax=axis, color="#16a34a")
    axis.set_title("Number of Complaints by Borough")
    axis.set_xlabel("Borough")
    axis.set_ylabel("Number of Complaints")
    axis.bar_label(axis.containers[0], padding=3)
    figure.tight_layout()
    borough_chart_path = VISUALIZATION_DIR / "complaints_by_borough.png"
    figure.savefig(borough_chart_path, dpi=150)
    plt.close(figure)
    chart_paths.append(borough_chart_path)
    print(f"Saved {borough_chart_path.name}")

    # Chart 3: current status distribution. This is the main value of the
    # official lookup API, which returns the latest status of each request.
    status_counts = cleaned_data["status"].value_counts()
    figure, axis = plt.subplots(figsize=(10, 6))
    status_counts.plot(kind="bar", ax=axis, color="#dc2626")
    axis.set_title("Service Request Status Distribution")
    axis.set_xlabel("Status")
    axis.set_ylabel("Number of Service Requests")
    axis.bar_label(axis.containers[0], padding=3)
    figure.tight_layout()
    status_chart_path = VISUALIZATION_DIR / "service_request_status.png"
    figure.savefig(status_chart_path, dpi=150)
    plt.close(figure)
    chart_paths.append(status_chart_path)
    print(f"Saved {status_chart_path.name}")

    return chart_paths


# ---------------------------------------------------------------------------
# Main execution
# ---------------------------------------------------------------------------
def main():
    """Run extract -> transform -> load -> visualize in order."""

    start_time = time.time()

    print("=" * 70)
    print("NYC 311 ETL PIPELINE")
    print("=" * 70)

    raw_data = extract_data()
    cleaned_data = transform_data(raw_data)
    load_summary = load_data(cleaned_data)
    chart_paths = visualize_data(cleaned_data)

    elapsed_seconds = time.time() - start_time

    print("\n" + "=" * 70)
    print("PIPELINE SUMMARY")
    print("=" * 70)
    print(f"Records extracted: {len(raw_data)}")
    print(f"Records after cleaning: {len(cleaned_data)}")
    print(f"Service request input file: {SR_NUMBERS_FILE}")
    print(f"Raw data file: {RAW_DATA_PATH}")
    print(f"Cleaned data file: {CLEANED_DATA_PATH}")
    print(
        f"Agencies inserted: {load_summary['agencies_inserted']} "
        f"(total: {load_summary['agencies_total']})"
    )
    print(
        f"Complaints inserted: {load_summary['complaints_inserted']} "
        f"(total: {load_summary['complaints_total']})"
    )
    print(f"Visualizations saved: {len(chart_paths)} in {VISUALIZATION_DIR}")
    print(f"Total runtime: {elapsed_seconds:.2f} seconds")
    print("\nNext step: run queries.sql in psql or pgAdmin for business analysis.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"\nPIPELINE FAILED: {error}")
        sys.exit(1)
