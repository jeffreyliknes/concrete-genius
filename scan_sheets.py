import os
import math
import argparse
import gspread
from google.oauth2.service_account import Credentials

# --- Config (env overrides allowed) ---
CREDS_PATH = os.getenv("GSERVICE_JSON_PATH", "concrete-genius-474518-099fcab717ec.json")
SHEET_ID   = os.getenv("SHEET_ID", "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs")

# Canonical master headers (kept stable; union from tabs can be added after these)
MASTER_HEADERS = [
    "company_name","domain","email","position","country","state","batch_name",
    "campaign_tool","campaign_sent","date_sent","reply_status","sales_forwarded","notes",
    "First Name","Contacted","Email Sent Date","Response","Follow-up Date",
    "dedupe_key","is_ready_mix","subject","email_draft","is_generic_email","bad_email"
]

def gs_client():
    creds = Credentials.from_service_account_file(
        CREDS_PATH,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ],
    )
    return gspread.authorize(creds)

def list_worksheets(sh):
    print("Worksheets found:")
    for ws in sh.worksheets():
        title = ws.title
        headers = ws.row_values(1)
        rows = ws.get_all_records(head=1, expected_headers=headers) if headers else []
        print(f" - {title}: {len(rows)} rows")
        for r in rows[-5:]:
            print("   ", {k: r.get(k) for k in ("company_name","domain","email","position","batch_name")})
        print()

def compute_dedupe_key(row):
    d = (row.get("domain") or "").strip().lower()
    e = (row.get("email") or "").strip().lower()
    if not d and not e:
        return ""
    return f"{d}|{e}"

def build_master(sh, master_title="Master", source_filter=None):
    """
    Build or refresh the 'Master' worksheet by unioning all rows from other tabs.
    - source_filter: optional list of tab names to include; if None, include every tab except 'Master'
    - de-duplicates by 'dedupe_key' (or domain|email if missing)
    """
    # Collect source worksheets
    sources = []
    for ws in sh.worksheets():
        t = ws.title
        if t == master_title:
            continue
        if source_filter is not None and t not in source_filter:
            continue
        sources.append(ws)

    # Find/create Master tab
    try:
        master = sh.worksheet(master_title)
    except gspread.WorksheetNotFound:
        # create with a safe column count; we'll update header anyway
        master = sh.add_worksheet(title=master_title, rows=1000, cols=max(26, len(MASTER_HEADERS)))

    # Union headers found in sources (keep MASTER_HEADERS order first)
    union_headers = list(MASTER_HEADERS)
    seen_cols = set(MASTER_HEADERS)
    for ws in sources:
        for h in ws.row_values(1):
            if h and h not in seen_cols:
                union_headers.append(h)
                seen_cols.add(h)

    # Gather rows with de-dupe
    seen_keys = set()
    out_rows = []
    for ws in sources:
        headers = ws.row_values(1)
        if not headers:
            continue
        recs = ws.get_all_records(head=1, expected_headers=headers)
        for r in recs:
            # normalize keys to union
            row = {h: (r.get(h) if r.get(h) is not None else "") for h in union_headers}
            # compute/ensure dedupe_key
            dk = row.get("dedupe_key") or compute_dedupe_key(row)
            row["dedupe_key"] = dk
            if not dk:
                # skip fully empty identifiers
                continue
            if dk in seen_keys:
                continue
            seen_keys.add(dk)
            # basic guard: require some identity
            if not (row.get("company_name") or row.get("domain")):
                continue
            out_rows.append([row.get(h, "") for h in union_headers])

    # Write to master in chunks
    # Clear and set header
    master.clear()
    master.update("1:1", [union_headers])

    if not out_rows:
        print("Master refreshed: 0 rows (no data found).")
        return

    CHUNK = 500
    for i in range(0, len(out_rows), CHUNK):
        master.append_rows(out_rows[i:i+CHUNK], value_input_option="USER_ENTERED")

    print(f"Master refreshed: wrote {len(out_rows)} rows, {len(union_headers)} columns.")

def main():
    parser = argparse.ArgumentParser(description="Scan Sheets or (re)build Master.")
    parser.add_argument("--build-master", action="store_true", help="Build/refresh the 'Master' tab from all state tabs.")
    parser.add_argument("--only", nargs="*", help="Optional list of tab names to include (default: all except Master).")
    parser.add_argument("--master-title", default="Master", help="Name of the master worksheet (default: Master).")
    args = parser.parse_args()

    gc = gs_client()
    sh = gc.open_by_key(SHEET_ID)

    if args.build_master:
        build_master(sh, master_title=args.master_title, source_filter=args.only)
    else:
        list_worksheets(sh)

if __name__ == "__main__":
    main()
    
