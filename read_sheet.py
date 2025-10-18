import re
import os
import gspread
from google.oauth2.service_account import Credentials

# ---- Config ----
CREDS_PATH = os.getenv("GSERVICE_JSON_PATH", "concrete-genius-474518-099fcab717ec.json")
SHEET_ID   = os.getenv("SHEET_ID", "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs")
WORKSHEET  = os.getenv("WORKSHEET", "TX_Leads")

# Columns you definitely want to keep (first occurrence wins if duplicated)
REQUIRED_ORDER = [
    "company_name", "domain", "email", "position", "country", "state", "batch_name",
    "campaign_tool", "campaign_sent", "date_sent", "reply_status", "sales_forwarded", "notes"
]

# Nice-to-have columns we add if missing
OPTIONAL_ADD = [
    "First Name", "Contacted", "Email Sent Date", "Response", "Follow-up Date",
    "dedupe_key", "is_ready_mix"
]

READY_MIX_REGEX = re.compile(r"(ready[-\s]?mix|redi[-\s]?mix|concrete)", re.I)

# ---- Helpers ----
def compute_first_name(email: str) -> str:
    """
    Derive first name from email local-part.
    Converts separators to spaces, takes first token, Title-Case.
    """
    if not email or "@" not in email:
        return ""
    local = email.split("@", 1)[0]
    local = re.sub(r"[._-]+", " ", local)
    token = local.strip().split(" ")[0]
    if not token or len(token) <= 1:
        return ""
    return token.capitalize()

def compute_is_ready_mix(company_name: str, domain: str) -> bool:
    text = f"{company_name or ''} {domain or ''}"
    return bool(READY_MIX_REGEX.search(text))

def build_unique_header(current_headers, required, optional):
    """
    Make header names unique (keep first occurrence), ensure required first (order),
    then any existing, then optional if missing.
    """
    seen = set()
    unique_in_order = []
    for h in current_headers:
        if not h:
            continue
        if h not in seen:
            seen.add(h)
            unique_in_order.append(h)

    final_headers = []

    # ensure required exist
    for h in required:
        if h not in unique_in_order:
            unique_in_order.append(h)

    # place required first in fixed order
    for h in required:
        if h not in final_headers:
            final_headers.append(h)

    # then existing-but-not-yet-added
    for h in unique_in_order:
        if h not in final_headers:
            final_headers.append(h)

    # then optional extras
    for h in optional:
        if h not in final_headers:
            final_headers.append(h)

    return final_headers

# ---- Auth ----
creds = Credentials.from_service_account_file(
    CREDS_PATH,
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ],
)
gc = gspread.authorize(creds)
ws = gc.open_by_key(SHEET_ID).worksheet(WORKSHEET)
print(f"Using Sheet ID={SHEET_ID}, worksheet='{WORKSHEET}', creds='{CREDS_PATH}'")

# ---- Inspect & normalize headers ----
current_headers = ws.row_values(1)
print("Current headers:", current_headers)

final_headers = build_unique_header(
    current_headers,
    REQUIRED_ORDER,
    OPTIONAL_ADD,
)

if final_headers != current_headers:
    ws.update(values=[final_headers], range_name="1:1")
    print("Header row normalized to:", final_headers)
else:
    print("Header row already normalized.")

# ---- Map header names to column indices (1-based) ----
headers = ws.row_values(1)
col_index = {name: idx+1 for idx, name in enumerate(headers)}

# ---- Fetch all data rows as grid, operate by columns for fewer requests ----
all_vals = ws.get_all_values()
if len(all_vals) <= 1:
    print("No data rows yet.")
else:
    print(f"Rows (including header): {len(all_vals)}")

# Prepare column arrays (extend to number of rows)
num_rows = max(2, len(all_vals))  # at least header+1
def get_col(name):
    c = col_index.get(name)
    if not c:
        return None, []
    # build column list length = num_rows
    col = []
    for r in range(num_rows):
        if r < len(all_vals) and c-1 < len(all_vals[r]):
            col.append(all_vals[r][c-1])
        else:
            col.append("")
    return c, col

# Pull needed columns
_, email_col = get_col("email")
_, first_name_col = get_col("First Name")
_, company_col = get_col("company_name")
_, domain_col = get_col("domain")
_, dedupe_col = get_col("dedupe_key")
_, is_rm_col = get_col("is_ready_mix")

# ---- Backfill First Name, dedupe_key, is_ready_mix ----
changed = False
for r in range(2, num_rows):
    # First Name
    if r < len(first_name_col):
        if not first_name_col[r] and r < len(email_col):
            fn = compute_first_name(email_col[r])
            if fn:
                first_name_col[r] = fn
                changed = True
    # dedupe_key
    if r < len(dedupe_col):
        if not dedupe_col[r]:
            d = (domain_col[r] or "").strip().lower()
            e = (email_col[r] or "").strip().lower()
            if d or e:
                dedupe_col[r] = f"{d}|{e}"
                changed = True
    # is_ready_mix
    if r < len(is_rm_col):
        if not is_rm_col[r]:
            comp = company_col[r] if r < len(company_col) else ""
            dom = domain_col[r] if r < len(domain_col) else ""
            isrm = "TRUE" if compute_is_ready_mix(comp, dom) else "FALSE"
            is_rm_col[r] = isrm
            changed = True

# ---- Push updates back (only if something changed) ----
if changed:
    updates = []
    # First Name
    c = col_index.get("First Name")
    if c:
        updates.append(("First Name", c, first_name_col))
    # dedupe_key
    c = col_index.get("dedupe_key")
    if c:
        updates.append(("dedupe_key", c, dedupe_col))
    # is_ready_mix
    c = col_index.get("is_ready_mix")
    if c:
        updates.append(("is_ready_mix", c, is_rm_col))

    for name, c, col in updates:
        # write from row 2 downward
        start = 2
        end = num_rows
        rng = f"{gspread.utils.rowcol_to_a1(start, c)}:{gspread.utils.rowcol_to_a1(end, c)}"
        ws.update(values=[[v] for v in col[start-1:end]], range_name=rng)
        print(f"Updated column '{name}' range {rng}")
else:
    print("No cell updates needed.")

# ---- Show a small sample back to the user ----
rows = ws.get_all_records()
print(f"Total rows: {len(rows)}")
for r in rows[:3]:
    print(r)
