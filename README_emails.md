# Email Composer Helper

This helper populates outreach subjects and email drafts for Google Sheet rows that already have email addresses.

## Prerequisites
- Python 3.9+
- `pip install -r requirements.txt` (installs `gspread` and dependencies)
- Service account credentials provided via either:
  - `GSERVICE_JSON_PATH` pointing to a local service-account JSON file, or
  - `GSERVICE_JSON` containing the JSON payload.
- Target Google Sheet ID exported in `SHEET_ID`.

## Usage
Activate your virtual environment, ensure the environment variables above are set, then run:

```bash
python scripts/compose_emails.py --worksheet TX_Leads --limit 50
```

Key flags:
- `--limit` caps the number of rows processed (omitting processes every eligible row).
- `--dry-run` previews the first three composed emails without writing to the sheet.

The script guarantees the worksheet contains the required columns, guesses first names when missing, and writes the new `subject` and `email_draft` values back to Google Sheets.
