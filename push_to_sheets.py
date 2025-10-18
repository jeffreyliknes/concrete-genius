# push_to_sheets.py
import sys, csv, gspread
from google.oauth2.service_account import Credentials

CREDS_PATH = "./concrete-genius-474518-099fcab717ec.json"
SHEET_ID   = "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs"
WORKSHEET  = "FL_Leads"
CSV_PATH   = sys.argv[1] if len(sys.argv) > 1 else "data/outputs/FL_contacts.csv"

creds = Credentials.from_service_account_file(
    CREDS_PATH,
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ],
)
gc = gspread.authorize(creds)

try:
    ws = gc.open_by_key(SHEET_ID).worksheet(WORKSHEET)
except gspread.exceptions.WorksheetNotFound:
    print(f"Error: Worksheet '{WORKSHEET}' not found in the spreadsheet.")
    sys.exit(1)

# clear existing rows except header
header = ws.row_values(1)
if header:
    ws.batch_clear(["A2:Z"])

with open(CSV_PATH, newline='', encoding='utf-8') as f:
    reader = csv.reader(f)
    rows = list(reader)
    if rows:
        if header and rows[0] == header:
            rows = rows[1:]  # skip header row in CSV
        ws.append_rows(rows, value_input_option="USER_ENTERED")

print(f"Uploaded {len(rows)} rows from {CSV_PATH} → {WORKSHEET}")
print(f"Access the sheet here: https://docs.google.com/spreadsheets/d/{SHEET_ID}")