# make_tab.py
import os, gspread
from google.oauth2.service_account import Credentials
import sys

# --- Config ---
SHEET_ID = os.getenv("SHEET_ID") or "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs"
CREDS = os.getenv("GSERVICE_JSON_PATH") or "./concrete-genius-474518-099fcab717ec.json"
NEW_TAB = sys.argv[1] if len(sys.argv) > 1 else "FL_Leads"  # pass state name as arg

# --- Auth ---
creds = Credentials.from_service_account_file(
    CREDS,
    scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"],
)
gc = gspread.authorize(creds)
sh = gc.open_by_key(SHEET_ID)

# --- Copy headers from TX_Leads ---
tx = sh.worksheet("TX_Leads")
headers = tx.row_values(1)

# --- Create or reset new tab ---
try:
    ws = sh.worksheet(NEW_TAB)
    print(f"Worksheet '{NEW_TAB}' already exists. Clearing contents...")
except gspread.WorksheetNotFound:
    ws = sh.add_worksheet(title=NEW_TAB, rows=1000, cols=len(headers))
    print(f"Worksheet '{NEW_TAB}' created.")

ws.clear()
ws.update("1:1", [headers])
print(f"{NEW_TAB} is ready with the same headers as TX_Leads.")