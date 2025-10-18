# verify_sheet.py
import gspread
from google.oauth2.service_account import Credentials
import itertools

CREDS_PATH = "concrete-genius-474518-099fcab717ec.json"
SHEET_ID   = "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs"
WS_NAME    = "CG Lead List"

creds = Credentials.from_service_account_file(
    CREDS_PATH,
    scopes=["https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive"],
)
ws = gspread.authorize(creds).open_by_key(SHEET_ID).worksheet(WS_NAME)

headers = ws.row_values(1)
rows = ws.get_all_records(head=1, expected_headers=headers)
print("Total rows:", len(rows))

# Show distinct batch_names
batches = sorted({r.get("batch_name","") for r in rows if r.get("batch_name")})
print("Batch names:", batches)

# Show last 10 rows for quick eyeball
print("\nLast 10 rows:")
for r in rows[-10:]:
    print({k: r.get(k) for k in ("company_name","domain","email","position","batch_name")})
    
