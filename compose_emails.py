import os, re
import gspread
from google.oauth2.service_account import Credentials
from gspread.cell import Cell
import argparse
from typing import List

EMAIL_RE = re.compile(r"^[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}$", re.I)

def clean_email(val: str) -> str:
    """Return a sanitized email; strip mailto:, trim, unquote. Return '' if it's a URL-like string."""
    if not val:
        return ""
    v = val.strip().strip('"').strip("'")
    if v.lower().startswith("mailto:"):
        v = v[7:]
    # Reject obvious URLs mistakenly placed in the email column
    if v.startswith("http://") or v.startswith("https://"):
        return ""
    return v

def is_valid_email(val: str) -> bool:
    """Basic RFC-5322-lite validation for emails."""
    return bool(EMAIL_RE.match(val or ""))

"""
compose_emails.py

Writes Gen 5 Mass Flow Mixer outreach drafts directly into Google Sheets.

Configuration:
  Environment variables:
    SHEET_ID              Google Sheet ID (required)
    WORKSHEET             Target tab name, e.g. "TX_Leads" or "IL_Leads"
    GSERVICE_JSON_PATH    Path to service account JSON
    STATE_FILTER          Only compose for rows matching this state (optional)
    BATCH_FILTER          Only compose for rows whose batch_name startswith this (optional)
    SKIP_GENERIC          "1/true/yes/on" to NOT compose for shared inboxes like info@, sales@

  Command-line flags (override env):
    --worksheet/-w        Worksheet/tab name (default from WORKSHEET env)
    --limit/-n            Max rows to update (0 = no limit)
    --force/-f            Overwrite existing subject/email_draft
    --skip-generic        Skip composing for generic inboxes (info@, sales@, ...)
"""

# === ENV SETUP ===
SHEET_ID = os.getenv("SHEET_ID") or "1NP8Bgul-4lUh8FszYZgifQNCCLf-eV-cmaLVjoMsqgs"
WORKSHEET = os.getenv("WORKSHEET") or "TX_Leads"
CREDS_PATH = os.getenv("GSERVICE_JSON_PATH") or "./concrete-genius-474518-099fcab717ec.json"
BATCH_FILTER = os.getenv("BATCH_FILTER")

# Set STATE_FILTER default to "TX" if not present
STATE_FILTER = os.getenv("STATE_FILTER") or "TX"
BATCH_FILTER = os.getenv("BATCH_FILTER")

def _env_bool(name: str, default: bool=False) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1","true","yes","on")

SKIP_GENERIC = _env_bool("SKIP_GENERIC", False)

# === GEN5 MIXER EMAIL TEMPLATES ===
TEMPLATES_SUBJECT = [
    "Smoother uptime & faster cycles with Gen 5 Mixers",
    "Reducing idle time across plants & trucks",
    "Gen 5 Mass Flow Mixers for your team",
    "A lighter, faster way to pour",
]

TEMPLATES_BODY = [
    (
        "Hi {salutation},\n\n"
        "I wanted to introduce our Gen 5 Mass Flow Concrete Mixers — designed to help keep pours continuous and minimize delays. "
        "With a lighter build and faster operation, they reduce idle time and maintenance.\n\n"
        "Could you let me know who manages your mixer fleet or plant operations? I’d be happy to send a spec sheet or brochure for review.\n\n"
        "Best,\nJeff"
    ),
    (
        "Hi {salutation},\n\n"
        "Quick intro to our Gen 5 Mass Flow Concrete Mixers — built to streamline cycles and keep crews moving. "
        "They’re lighter, faster, and cut the idle time that slows down pours.\n\n"
        "If helpful, I can send a one-pager or brochure. Who’s the right person to loop in on mixer fleet or plant ops?\n\n"
        "Best,\nJeff"
    ),
    (
        "Hello {salutation},\n\n"
        "Sharing our Gen 5 Mass Flow Concrete Mixers: lighter chassis, faster cycles, and less maintenance to keep pours on schedule. "
        "Many teams are using them to reduce delays across plants and trucks.\n\n"
        "Happy to forward a spec sheet or brochure — who should I send it to on your side?\n\n"
        "Best,\nJeff"
    ),
    (
        "Hi {salutation},\n\n"
        "Our Gen 5 Mass Flow Concrete Mixers are built for continuous pours with fewer slowdowns. "
        "They help cut idle time and maintenance, improving uptime across plants and trucks.\n\n"
        "Can I send a spec sheet or brochure? If you’re not the right contact, who manages mixer fleet or plant ops?\n\n"
        "Best,\nJeff"
    ),
]

# --- Generic mailbox detection ---
GENERIC_LOCALS = {
    "info","sales","contact","support","hello","help","team","marketing",
    "admin","billing","accounts","accounting","finance","payables","ap",
    "hr","jobs","careers","office","orders","service","services",
    "dispatch","quotes","estimating","estimate"
}
GENERIC_PREFIXES = ("info","sales","contact","support","hello","help")

def is_generic_email(email: str) -> bool:
    """Return True if local-part looks like a shared mailbox (info@, sales@, etc.)."""
    if not email:
        return True
    local = email.split("@", 1)[0].strip().lower()
    if local in GENERIC_LOCALS:
        return True
    return any(local.startswith(p) for p in GENERIC_PREFIXES)

def extract_first_name(email: str) -> str:
    """Try to get a human first name from the email local-part; return '' if generic."""
    if not email:
        return ""
    if not is_valid_email(email):
        return ""
    local = email.split("@", 1)[0].strip().lower()
    if is_generic_email(local):
        return ""
    # split on common separators, strip non-letters
    parts = re.split(r"[._+\-]", local)
    if not parts:
        return ""
    token = re.sub(r"[^a-z]", "", parts[0])
    return token.title() if token else ""

def main():
    parser = argparse.ArgumentParser(description="Write Gen 5 email drafts into Google Sheets.")
    parser.add_argument("--worksheet", "-w", default=WORKSHEET, help="Worksheet/tab name (default from WORKSHEET env)")
    parser.add_argument("--limit", "-n", type=int, default=0, help="Max rows to update (0 = no limit)")
    parser.add_argument("--force", "-f", action="store_true", help="Overwrite existing subject/email_draft")
    parser.add_argument("--skip-generic", action="store_true", help="Skip composing for generic inboxes (info@, sales@, ...)")
    parser.add_argument("--sheet-id", default=SHEET_ID, help="Override Google Sheet ID (default from SHEET_ID env)")
    parser.add_argument("--debug", action="store_true", help="Log skip reasons and counts for each row")
    # --- TX retag/cleanup CLI utilities ---
    parser.add_argument("--set-state", metavar="STATE", help="Force-set the 'state' column to this value for all rows (no composing).")
    parser.add_argument("--rename-batch-prefix", nargs=2, metavar=("OLD","NEW"),
                        help="If batch_name starts with OLD, rewrite to NEW + remainder (no composing). Example: --rename-batch-prefix FL_ TX_")
    parser.add_argument("--apply-only", action="store_true", help="When used with --set-state/--rename-batch-prefix, apply changes and exit without composing emails.")
    args = parser.parse_args()
    target_ws = args.worksheet or WORKSHEET
    limit = args.limit or 0
    force = args.force
    skip_generic = args.skip_generic or SKIP_GENERIC
    sheet_id_eff = args.sheet_id or SHEET_ID
    debug = args.debug

    def dbg(msg: str):
        if debug:
            print(msg)

    print(f"Using SHEET_ID={sheet_id_eff}, worksheet='{target_ws}', creds='{CREDS_PATH}'")

    # Auth
    creds = Credentials.from_service_account_file(
        CREDS_PATH,
        scopes=["https://www.googleapis.com/auth/spreadsheets",
                "https://www.googleapis.com/auth/drive"]
    )
    gc = gspread.authorize(creds)
    try:
        ws = gc.open_by_key(sheet_id_eff).worksheet(target_ws)
    except gspread.WorksheetNotFound:
        # Helpful debug: list available tabs before raising
        available = [w.title for w in gc.open_by_key(sheet_id_eff).worksheets()]
        raise SystemExit(f"Worksheet '{target_ws}' not found. Available tabs: {available}")

    # Header map
    headers = ws.row_values(1)
    idx = {h: i + 1 for i, h in enumerate(headers)}

    # Ensure required columns exist
    for col in ["subject", "email_draft", "First Name", "is_generic_email", "bad_email"]:
        if col not in idx:
            headers.append(col)
            ws.update(range_name="1:1", values=[headers])
            idx = {h: i + 1 for i, h in enumerate(headers)}

    # Fetch all values once
    rows = ws.get_all_values()

    # --- Optional retag/cleanup mode (fix state and/or batch prefixes) ---
    if args.set_state or args.rename_batch_prefix:
        fills: list[Cell] = []
        changed_state = changed_batch = 0
        # Ensure columns exist
        for col in ["state", "batch_name"]:
            if col not in idx:
                headers.append(col)
                ws.update(range_name="1:1", values=[headers])
                idx = {h: i + 1 for i, h in enumerate(headers)}
        for rnum, row in enumerate(rows[1:], start=2):
            def g(col):
                return row[idx[col] - 1].strip() if idx[col] <= len(row) else ""
            if args.set_state:
                cur = g("state")
                if cur != args.set_state:
                    fills.append(Cell(row=rnum, col=idx["state"], value=args.set_state))
                    changed_state += 1
            if args.rename_batch_prefix:
                old, new = args.rename_batch_prefix
                curb = g("batch_name")
                if curb.startswith(old):
                    fills.append(Cell(row=rnum, col=idx["batch_name"], value=new + curb[len(old):]))
                    changed_batch += 1
        if fills:
            ws.update_cells(fills, value_input_option="USER_ENTERED")
        print(f"Retag complete: state_changed={changed_state}, batch_prefix_changed={changed_batch}")
        if args.apply_only:
            return
        # refresh rows after retag before composing
        rows = ws.get_all_values()
    updates: list[Cell] = []
    fills: list[Cell] = []
    updated_rows = 0

    skipped_invalid = skipped_has_draft = skipped_filters = skipped_generic = 0
    eligible_considered = 0

    for rnum, row in enumerate(rows[1:], start=2):
        def g(col):
            return row[idx[col] - 1].strip() if idx[col] <= len(row) else ""

        company   = g("company_name")
        email     = g("email")

        # Sanitize & validate email
        email_clean = clean_email(email)
        if email_clean != email:
            # write the cleaned value back
            fills.append(Cell(row=rnum, col=idx["email"], value=email_clean))
        email = email_clean

        # If it's not a real email (URLs, blanks, etc.), flag and skip composing
        if not is_valid_email(email):
            if "bad_email" in idx:
                fills.append(Cell(row=rnum, col=idx["bad_email"], value="TRUE"))
            skipped_invalid += 1
            dbg(f"[row {rnum}] skip: invalid email '{email}'")
            continue

        subject   = g("subject")
        draft     = g("email_draft")
        state     = g("state")
        batch     = g("batch_name")

        # Only compose when there is a valid email; if not forcing, require empty subject/draft
        if not email:
            skipped_invalid += 1
            dbg(f"[row {rnum}] skip: blank email")
            continue
        if not force and (subject or draft):
            skipped_has_draft += 1
            dbg(f"[row {rnum}] skip: already has subject/draft (use --force to overwrite)")
            continue
        if STATE_FILTER and state != STATE_FILTER:
            skipped_filters += 1
            dbg(f"[row {rnum}] skip: state '{state}' != STATE_FILTER '{STATE_FILTER}'")
            continue
        if BATCH_FILTER and (not batch or not batch.startswith(BATCH_FILTER)):
            skipped_filters += 1
            dbg(f"[row {rnum}] skip: batch '{batch}' does not start with '{BATCH_FILTER}'")
            continue

        generic = is_generic_email(email)
        fname   = extract_first_name(email)

        # Optional: skip composing for generic inboxes
        if skip_generic and generic:
            fills.append(Cell(row=rnum, col=idx["is_generic_email"], value="TRUE"))
            if "First Name" in idx and fname:
                fills.append(Cell(row=rnum, col=idx["First Name"], value=fname))
            skipped_generic += 1
            dbg(f"[row {rnum}] skip: generic inbox '{email}' (use --force without --skip-generic to include)")
            continue

        # Salutation choice
        eligible_considered += 1
        salutation = fname if fname else (f"{company} team" if company else "there")

        # Pick a subject/body deterministically but varied by row number
        subj = TEMPLATES_SUBJECT[rnum % len(TEMPLATES_SUBJECT)]
        body = TEMPLATES_BODY[rnum % len(TEMPLATES_BODY)].format(salutation=salutation)

        updates.extend([
            Cell(row=rnum, col=idx["subject"], value=subj),
            Cell(row=rnum, col=idx["email_draft"], value=body),
        ])
        fills.append(Cell(row=rnum, col=idx["is_generic_email"], value="TRUE" if generic else "FALSE"))
        if "First Name" in idx and fname:
            fills.append(Cell(row=rnum, col=idx["First Name"], value=fname))
        updated_rows += 1
        if limit and updated_rows >= limit:
            break

    # Push batched updates
    if fills:
        ws.update_cells(fills, value_input_option="USER_ENTERED")
    if updates:
        ws.update_cells(updates, value_input_option="USER_ENTERED")

    if debug:
        print(f"Summary: eligible_considered={eligible_considered}, updated={updated_rows}, "
              f"skipped_invalid={skipped_invalid}, skipped_has_draft={skipped_has_draft}, "
              f"skipped_filters={skipped_filters}, skipped_generic={skipped_generic}")

    print(f"Updated {updated_rows} rows with Gen 5 email drafts. "
          f"{'(generic emails skipped)' if skip_generic else ''}")

if __name__ == "__main__":
    main()