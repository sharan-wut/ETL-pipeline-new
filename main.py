"""NYC 311 ETL pipeline: extract API records, clean them, load PostgreSQL, and chart them."""

import json
import os
from pathlib import Path
import matplotlib
matplotlib.use("Agg")  # Save images to files instead of opening a window.
import matplotlib.pyplot as plt
import pandas as pd
import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ---------------------------------------------------------------------------
# Shared settings. These values stay the same during one pipeline run.
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
VISUALIZATION_DIR = BASE_DIR / "visualizations"
SR_FILE = DATA_DIR / "sr_numbers.txt"
RAW_FILE = DATA_DIR / "raw_data.json"
CLEANED_FILE = DATA_DIR / "cleaned_data.csv"
API_URL = "https://api.nyc.gov/public/api/GetServiceRequestList"
BATCH_SIZE = 20
TIMEOUT = 30
STATUS_LABELS = {"614110001": "Open", "614110002": "In Progress",
                 "614110000": "Cancelled", "614110003": "Closed"}
CLOSED_CODE = "614110003"
VALID_BOROUGHS = {"BROOKLYN", "QUEENS", "BRONX", "MANHATTAN", "STATEN ISLAND"}
load_dotenv(BASE_DIR / ".env")  # Keep the API key and password outside this file.

# ---------------------------------------------------------------------------
# 1. EXTRACT: read request numbers, call the API, and save the raw JSON.
# ---------------------------------------------------------------------------
def extract_data():
    """Look up service request numbers and return them as a DataFrame."""
    print("[1/4] Extracting data from the NYC 311 API...")
    api_key = os.getenv("NYC_311_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("NYC_311_API_KEY is missing. Add your key to .env.")
    # Read the input file. Blank lines and lines starting with # are ignored.
    if not SR_FILE.exists():
        raise RuntimeError(f"Input file not found: {SR_FILE}")
    sr_numbers = []
    for line in SR_FILE.read_text(encoding="utf-8").splitlines():
        number = line.strip().upper()
        if number and not number.startswith("#"):
            sr_numbers.append(number)
    if not sr_numbers:
        raise RuntimeError(f"No service request numbers found in {SR_FILE}.")
    sr_numbers = list(dict.fromkeys(sr_numbers))  # Remove repeated numbers.
    # The subscription key must be sent in the header on every API request.
    headers = {"Accept": "application/json", "Content-Type": "application/json",
               "Ocp-Apim-Subscription-Key": api_key}
    records, not_found = [], []
    for start in range(0, len(sr_numbers), BATCH_SIZE):
        batch = sr_numbers[start:start + BATCH_SIZE]
        try:
            response = requests.post(API_URL, headers=headers,
                                     json={"SRNumbers": batch}, timeout=TIMEOUT)
            if response.status_code in (401, 403):
                raise RuntimeError("NYC 311 API key is invalid or not subscribed.")
            # A 404 means none of the numbers in this batch were found.
            if response.status_code != 404:
                response.raise_for_status()  # Raise for other HTTP errors.
        except requests.exceptions.RequestException as error:
            raise RuntimeError(f"NYC 311 API request failed: {error}") from error

        if response.status_code == 404:
            not_found.extend(batch)
            continue
        try:
            payload = response.json()
        except ValueError as error:
            raise RuntimeError("The API did not return valid JSON.") from error

        # Matching service requests are inside the API's SRResponses list.
        batch_records = payload.get("SRResponses", [])
        records.extend(batch_records)
        returned = {str(r.get("SRNumber", "")).strip().upper() for r in batch_records}
        not_found.extend([number for number in batch if number not in returned])
    if not records:
        raise RuntimeError("No service requests were found by the API.")

    not_found = list(dict.fromkeys(not_found))
    raw_payload = {"requested_sr_numbers": sr_numbers, "not_found": not_found,
                   "SRResponses": records}
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    RAW_FILE.write_text(json.dumps(raw_payload, indent=2), encoding="utf-8")
    print(f"Extracted {len(records)} record(s); saved raw data to {RAW_FILE}")
    if not_found:
        print(f"Warning: {len(not_found)} request number(s) were not found.")
    return pd.DataFrame(records)

# ---------------------------------------------------------------------------
# 2. TRANSFORM: map fields, clean values, validate dates, and save CSV.
# ---------------------------------------------------------------------------
def transform_data(raw_data):
    """Clean the raw API DataFrame and return the final analysis dataset."""
    print("[2/4] Transforming and cleaning data...")
    mapped = []
    for item in raw_data.to_dict("records"):
        status_code = str(item.get("Status") or "").strip()
        agency_name = str(item.get("Agency") or "").strip()
        address = item.get("Address") or {}
        borough = address.get("Borough") if isinstance(address, dict) else None
        # The API has no close-date field, so use its update date for Closed items.
        closed_date = (item.get("ResolutionActionUpdatedDate")
                       if status_code == CLOSED_CODE else None)
        # Translate official API field names into our database column names.
        mapped.append({
            "unique_key": item.get("SRNumber"),
            "complaint_type": item.get("Problem"),
            "borough": borough,
            "agency_id": agency_name.upper().replace(" ", "_") or "UNKNOWN",
            "agency_name": agency_name or "Unknown Agency",
            "created_date": item.get("DateTimeSubmitted"),
            "closed_date": closed_date,
            "status": STATUS_LABELS.get(status_code, "Unknown"),
        })
    cleaned = pd.DataFrame(mapped)
    # Trim extra spaces so similar text values are not treated as different.
    text_columns = ["unique_key", "complaint_type", "borough", "agency_id",
                    "agency_name", "status"]
    for column in text_columns:
        cleaned[column] = cleaned[column].astype("string").str.strip()
    cleaned[text_columns] = cleaned[text_columns].replace("", pd.NA)
    # Drop rows with no ID, then keep only the first row for each duplicate ID.
    cleaned = cleaned.dropna(subset=["unique_key"]).copy()
    duplicate_count = cleaned.duplicated(subset=["unique_key"]).sum()
    cleaned = cleaned.drop_duplicates(subset=["unique_key"]).copy()
    # Fill missing descriptions with placeholders instead of losing whole rows.
    cleaned["complaint_type"] = cleaned["complaint_type"].fillna("Unknown")
    cleaned["agency_id"] = cleaned["agency_id"].fillna("UNKNOWN")
    cleaned["agency_name"] = cleaned["agency_name"].fillna("Unknown Agency")
    cleaned["status"] = cleaned["status"].fillna("Unknown")
    # Standardize boroughs; unexpected values become UNKNOWN.
    cleaned["borough"] = cleaned["borough"].fillna("UNKNOWN").str.upper()
    cleaned.loc[~cleaned["borough"].isin(VALID_BOROUGHS), "borough"] = "UNKNOWN"
    # Convert date text to timestamps; errors="coerce" turns invalid dates into NaT.
    cleaned["created_date"] = pd.to_datetime(cleaned["created_date"], errors="coerce")
    cleaned["closed_date"] = pd.to_datetime(cleaned["closed_date"], errors="coerce")
    # Reject rows with no created date or a close date before the created date.
    bad_dates = cleaned["created_date"].isna() | (cleaned["closed_date"].notna() &
                (cleaned["closed_date"] < cleaned["created_date"]))
    cleaned = cleaned[~bad_dates].copy()
    # Resolution time is hours from creation to close; open requests stay empty.
    difference = cleaned["closed_date"] - cleaned["created_date"]
    cleaned["resolution_hours"] = (difference.dt.total_seconds() / 3600).round(2)
    final_columns = ["unique_key", "complaint_type", "borough", "agency_id",
                     "agency_name", "created_date", "closed_date",
                     "resolution_hours", "status"]
    cleaned = cleaned[final_columns].reset_index(drop=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cleaned.to_csv(CLEANED_FILE, index=False)
    print(f"Removed {duplicate_count} duplicate(s) and {int(bad_dates.sum())} bad-date row(s).")
    print(f"Cleaned {len(cleaned)} record(s); saved {CLEANED_FILE}")
    return cleaned

# ---------------------------------------------------------------------------
# 3. LOAD: create two PostgreSQL tables and append only new records.
# ---------------------------------------------------------------------------
def load_data(cleaned_data):
    """Create the agencies and complaints tables and insert new rows."""
    print("[3/4] Loading data into PostgreSQL...")
    user = os.getenv("DB_USER", "postgres")
    password = os.getenv("DB_PASSWORD", "")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    database = os.getenv("DB_NAME", "nyc311")
    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    # create_engine makes the connection; SELECT 1 checks it immediately.
    try:
        engine = create_engine(url)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except Exception as error:
        raise RuntimeError("Could not connect to PostgreSQL. Check .env.") from error
    # Agencies come first because complaints has a foreign key to agencies.
    with engine.begin() as connection:
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS agencies (
                agency_id TEXT PRIMARY KEY, agency_name TEXT NOT NULL);
        """))
        connection.execute(text("""
            CREATE TABLE IF NOT EXISTS complaints (
                unique_key TEXT PRIMARY KEY, complaint_type TEXT NOT NULL,
                borough TEXT NOT NULL,
                agency_id TEXT NOT NULL REFERENCES agencies(agency_id),
                created_date TIMESTAMP NOT NULL, closed_date TIMESTAMP,
                resolution_hours NUMERIC(12, 2), status TEXT NOT NULL);
        """))
    # Read existing keys so repeated runs do not insert the same records again.
    with engine.connect() as connection:
        old_agencies = {row[0] for row in
                        connection.execute(text("SELECT agency_id FROM agencies"))}
        old_complaints = {row[0] for row in
                          connection.execute(text("SELECT unique_key FROM complaints"))}
    # One agency can have many complaints, so store each agency only once.
    agencies = (cleaned_data[["agency_id", "agency_name"]]
                .drop_duplicates(subset=["agency_id"]).reset_index(drop=True))
    agencies = agencies[~agencies["agency_id"].isin(old_agencies)]
    complaints = cleaned_data.drop(columns=["agency_name"]).copy()
    complaints = complaints[~complaints["unique_key"].isin(old_complaints)]
    # to_sql appends only the new rows; the primary keys prevent duplicates.
    if not agencies.empty:
        agencies.to_sql("agencies", engine, if_exists="append", index=False)
    if not complaints.empty:
        complaints.to_sql("complaints", engine, if_exists="append", index=False)
    print(f"Inserted {len(agencies)} agency row(s) and {len(complaints)} complaint row(s).")
    return len(agencies), len(complaints)

# ---------------------------------------------------------------------------
# 4. VISUALIZE: create three simple bar charts with Matplotlib.
# ---------------------------------------------------------------------------
def visualize_data(cleaned_data):
    """Save charts for complaint types, boroughs, and request statuses."""
    print("[4/4] Creating visualizations...")
    VISUALIZATION_DIR.mkdir(parents=True, exist_ok=True)
    # value_counts() counts categories; head(10) keeps the top complaint types.
    charts = [
        ("complaint_type", "Top 10 Complaint Types", "top_10_complaint_types.png", 10),
        ("borough", "Complaints by Borough", "complaints_by_borough.png", None),
        ("status", "Request Status Distribution", "service_request_status.png", None)]
    for column, title, filename, limit in charts:
        counts = cleaned_data[column].value_counts()
        if limit:
            counts = counts.head(limit)
        plt.figure(figsize=(9, 5))
        counts.plot(kind="bar")
        plt.title(title)
        plt.xlabel(column)
        plt.ylabel("Number of requests")
        plt.tight_layout()
        plt.savefig(VISUALIZATION_DIR / filename)
        plt.close()  # Close each figure so memory does not build up.
        print(f"Saved {filename}")

# ---------------------------------------------------------------------------
# Main execution block: run the four ETL steps in order.
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    try:
        raw_data = extract_data()
        cleaned_data = transform_data(raw_data)
        load_data(cleaned_data)
        visualize_data(cleaned_data)
        print("Pipeline completed successfully.")
    except Exception as error:
        print(f"PIPELINE FAILED: {error}")
