
import logging

import google.auth
from googleapiclient.discovery import build

logger = logging.getLogger(__name__)

SPREADSHEETS = {
    "support_refunds_disputes": {
        "spreadsheet_id": "1wgYpJDAdkBI7t07QJBB2QaJilUW-0lnTa5xGudtKSIs",
        "tab": "Sheet1",
    },
    "restuarant_commission_contracts": {
        "spreadsheet_id": "1bS-w1OAu7kqwXDcIGclg003EcK4bY5jkDx7wV2ZS6mQ",
        "tab": "Sheet1",
    },
    "marketing_campaigns_promos": {
        "spreadsheet_id": "1pSw6M9gJPYc2Bh-MoxNFXzIhKInHYn1LqNTiaAMX0hw",
        "tab": "Sheet1",
    },
    "courier_shifts_incentives": {
        "spreadsheet_id": "1U4cIiT0YdzkqFobK7-EjkGwznn5oASP7YI-RDiKqkYc",
        "tab": "Sheet1",
    },
}

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly",
]


def get_sheets_client():
    """Create an authenticated Google Sheets API client."""
    credentials, _ = google.auth.default(scopes=SCOPES)

    return build(
        "sheets",
        "v4",
        credentials=credentials,
        cache_discovery=False,
    )


def extract_spreadsheet(
    sheets_client,
    dataset_name: str,
    spreadsheet_config: dict,
) -> dict:
    """Extract a spreadsheet tab into column names and row records."""

    spreadsheet_id = spreadsheet_config["spreadsheet_id"]
    tab_name = spreadsheet_config["tab"]

    response = (
        sheets_client.spreadsheets()
        .values()
        .get(
            spreadsheetId=spreadsheet_id,
            range=f"'{tab_name}'",
            valueRenderOption="UNFORMATTED_VALUE",
        )
        .execute()
    )

    values = response.get("values", [])

    if not values:
        raise ValueError(f"No data found in spreadsheet: {dataset_name}")

    headers = values[0]

    if not headers or any(not str(header).strip() for header in headers):
        raise ValueError(f"Empty column name found in {dataset_name}")

    if len(headers) != len(set(headers)):
        raise ValueError(f"Duplicate column names found in {dataset_name}")

    records = []

    for row_number, row in enumerate(values[1:], start=2):
        if len(row) > len(headers):
            raise ValueError(
                f"Unexpected extra columns in {dataset_name}, "
                f"row {row_number}"
            )

        if not row:
            continue

        padded_row = row + [None] * (len(headers) - len(row))

        if all(value in (None, "") for value in padded_row):
            continue

        records.append(dict(zip(headers, padded_row)))

    logger.info(
        "Extracted %s records from Google Sheet %s",
        len(records),
        dataset_name,
    )

    return {
        "dataset": dataset_name,
        "source_file": dataset_name,
        "source_tab": tab_name,
        "columns": headers,
        "records": records,
    }
