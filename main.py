# main.py
import os, json
from typing import List, Dict, Any
from fastapi import FastAPI, Request, HTTPException
from pydantic import BaseModel
from google.oauth2.service_account import Credentials
import gspread
from gspread.utils import rowcol_to_a1
import requests

SHEET_ID = os.getenv("SHEET_ID", "1k65Xr89zwWo-rbG5Hg6ZH-Mo7405CzL9sKETHQPnHEQ")
HUNTER_API_KEY = os.getenv("HUNTER_API_KEY", "")

# ---- GOOGLE AUTH HELPERS ----

def gs_client(service_json: str):
    creds = Credentials.from_service_account_info(
        json.loads(service_json),
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ],
    )
    return gspread.authorize(creds)


def get_client():
    """Return an authorized gspread client using either GSERVICE_JSON_PATH or GSERVICE_JSON."""
    service_path = os.getenv("GSERVICE_JSON_PATH")
    service_json = None
    if service_path and os.path.exists(service_path):
        with open(service_path, "r") as f:
            service_json = f.read()
    else:
        service_json = os.getenv("GSERVICE_JSON")
    if not service_json:
        raise HTTPException(status_code=500, detail="Missing GSERVICE_JSON or GSERVICE_JSON_PATH")
    return gs_client(service_json)

# ---- MCP MODELS (simplified) ----
class CallToolArgs(BaseModel):
    name: str
    arguments: Dict[str, Any] = {}

app = FastAPI()

# ---- MCP: list available tools ----
@app.get("/mcp")
async def list_tools():
    return {
        "tools": [
            {
                "name": "append_rows",
                "description": "Append rows to a Google Sheet worksheet",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "sheet_id": {"type": "string"},
                        "worksheet": {"type": "string"},
                        "headers": {"type": "array", "items": {"type": "string"}},
                        "rows": {"type": "array", "items": {"type": "object"}},
                    },
                    "required": ["worksheet", "headers", "rows"]
                }
            },
            {
                "name": "upsert_rows",
                "description": "Upsert rows into a worksheet using key_fields (e.g. ['domain','email'])",
                "input_schema": {
                    "type": "object",
                    "properties": {
                        "sheet_id": {"type": "string"},
                        "worksheet": {"type": "string"},
                        "headers": {"type": "array", "items": {"type": "string"}},
                        "key_fields": {"type": "array", "items": {"type": "string"}},
                        "rows": {"type": "array", "items": {"type": "object"}},
                    },
                    "required": ["worksheet", "headers", "key_fields", "rows"]
                }
            }
        ]
    }

def get_ws(client, sheet_id: str, worksheet: str, headers: List[str]):
    """
    Open or create the worksheet and ensure the required headers exist in row 1.
    This is NON-DESTRUCTIVE: it never clears or resizes the sheet.
    If the sheet already has extra columns, they are preserved and we only append
    any missing required headers to the end of row 1 (preserving existing order).
    """
    sh = client.open_by_key(sheet_id)
    try:
        ws = sh.worksheet(worksheet)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=worksheet, rows=1000, cols=max(10, len(headers)))
        ws.update("1:1", [headers])
        return ws

    # Read existing header row (may be empty or contain extra columns)
    existing = ws.row_values(1) or []
    existing_lower = [h.strip().lower() for h in existing]

    if not existing:
        # Empty tab: seed headers once
        ws.update("1:1", [headers])
        return ws

    # Append any missing required headers to the end of row 1, preserving existing ones
    missing = [h for h in headers if h.lower() not in existing_lower]
    if missing:
        new_headers = existing + missing
        ws.update("1:1", [new_headers])

    return ws

def to_row_list(headers: List[str], d: Dict[str, Any]) -> List[str]:
    return [str(d.get(h, "")) for h in headers]

# ---- Helper to resolve sheet_id ----
def resolve_sheet_id(args: Dict[str, Any]) -> str:
    sid = args.get("sheet_id") or SHEET_ID
    if not sid:
        raise HTTPException(status_code=400, detail="sheet_id missing and SHEET_ID not set")
    return sid

# ---- MCP: call a tool ----
@app.post("/mcp")
async def call_tool(req: Request):
    # Auth: stricter Bearer parsing
    token = os.getenv("MCP_TOKEN")
    auth = req.headers.get("authorization", "")
    if token:
        provided = auth
        if auth.lower().startswith("bearer "):
            provided = auth.split(" ", 1)[1].strip()
        else:
            provided = auth.strip()
        if provided != token:
            raise HTTPException(status_code=401, detail="Unauthorized")

    body = await req.json()
    name = body.get("name")
    args = body.get("arguments", {})

    client = get_client()

    if name == "append_rows":
        sheet_id = resolve_sheet_id(args)
        worksheet = args["worksheet"]
        headers = args["headers"]
        rows = args["rows"]  # list of dicts
        ws = get_ws(client, sheet_id, worksheet, headers)
        values = [to_row_list(headers, r) for r in rows]
        if values:
            ws.append_rows(values, value_input_option="USER_ENTERED")
        return {"result": f"Appended {len(values)} rows to {worksheet}."}

    if name == "upsert_rows":
        sheet_id = resolve_sheet_id(args)
        worksheet = args["worksheet"]
        headers = args["headers"]
        key_fields = [k.lower() for k in args["key_fields"]]
        rows = args["rows"]

        ws = get_ws(client, sheet_id, worksheet, headers)
        # build index
        all_vals = ws.get_all_values()
        hdr = [h.lower() for h in all_vals[0]] if all_vals else [h.lower() for h in headers]
        index = {}
        for i, row in enumerate(all_vals[1:], start=2):
            rowmap = {hdr[j]: row[j] if j < len(row) else "" for j in range(len(hdr))}
            key = tuple(rowmap.get(k, "").lower() for k in key_fields)
            index[key] = i

        updates = 0
        appends = []
        for r in rows:
            row_vals = to_row_list(headers, r)
            key = tuple(str(r.get(k, "")).lower() for k in key_fields)
            if key in index:
                rownum = index[key]
                end_a1 = rowcol_to_a1(rownum, len(headers))
                ws.update(f"A{rownum}:{end_a1}", [row_vals], value_input_option="USER_ENTERED")
                updates += 1
            else:
                appends.append(row_vals)

        if appends:
            ws.append_rows(appends, value_input_option="USER_ENTERED")
        return {"result": f"Upserted {updates} updated, {len(appends)} appended."}

    raise HTTPException(status_code=400, detail=f"Unknown tool: {name}")

@app.get("/health")
async def health():
    return {"ok": True, "sheet_env": bool(SHEET_ID)}

# ---- HUNTER.IO INTEGRATION (DIRECT REST, NO MCP) ----

def _hunter_domain_search(domain: str, limit: int = 10) -> dict:
    """
    Minimal wrapper around Hunter Domain Search REST API.
    Returns raw JSON dict. Raises HTTPException on errors.
    """
    if not HUNTER_API_KEY:
        raise HTTPException(status_code=500, detail="HUNTER_API_KEY not set in environment")
    try:
        resp = requests.get(
            "https://api.hunter.io/v2/domain-search",
            params={"domain": domain, "limit": limit, "api_key": HUNTER_API_KEY},
            timeout=30,
        )
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Hunter request failed: {e}")
    if resp.status_code != 200:
        raise HTTPException(status_code=resp.status_code, detail=f"Hunter error: {resp.text}")
    try:
        return resp.json()
    except ValueError:
        raise HTTPException(status_code=502, detail="Hunter returned non-JSON response")

def _map_domain_search_to_rows(payload: dict, state_value: str, batch_name: str) -> List[Dict[str, Any]]:
    """
    Map Hunter domain-search JSON into a list of row dicts suitable for Sheets.
    Headers expected by our Sheets writer:
    ["company_name","domain","email","position","country","state","batch_name"]
    """
    data = payload.get("data") or {}
    org = data.get("organization") or ""
    domain = data.get("domain") or ""
    country = data.get("country") or ""
    emails = data.get("emails") or []

    rows: List[Dict[str, Any]] = []
    # If Hunter returns emails, create one row per email.
    for e in emails:
        rows.append({
            "company_name": org,
            "domain": domain,
            "email": e.get("value") or "",
            "position": e.get("position") or e.get("position_raw") or "",
            "country": country,
            "state": state_value,
            "batch_name": batch_name,
        })

    # If no emails were found, still emit a single company row so we retain the org/domain.
    if not rows:
        rows.append({
            "company_name": org,
            "domain": domain,
            "email": "",
            "position": "",
            "country": country,
            "state": state_value,
            "batch_name": batch_name,
        })
    return rows

@app.post("/hunter/domain_search")
async def hunter_domain_search(body: Dict[str, Any]):
    """
    POST JSON: {"domain": "example.com", "limit": 5}
    Returns raw Hunter domain-search JSON.
    """
    domain = (body.get("domain") or "").strip()
    limit = int(body.get("limit") or 10)
    if not domain:
        raise HTTPException(status_code=400, detail="Missing 'domain'")
    return _hunter_domain_search(domain, limit)

@app.post("/hunter/domain_search_to_sheets")
async def hunter_domain_search_to_sheets(body: Dict[str, Any]):
    """
    POST JSON:
    {
      "domain": "example.com",
      "limit": 5,
      "sheet_id": "<optional, defaults to SHEET_ID env>",
      "worksheet": "Concrete Genius Leads",
      "state": "TX",
      "batch_name": "TX_2025_10_A"
    }
    Appends mapped rows into Google Sheets and returns counts and a sample.
    """
    domain = (body.get("domain") or "").strip()
    limit = int(body.get("limit") or 10)
    worksheet = body.get("worksheet") or "Concrete Genius Leads"
    state_value = body.get("state") or ""
    batch_name = body.get("batch_name") or ""
    sheet_id = body.get("sheet_id") or SHEET_ID

    if not domain:
        raise HTTPException(status_code=400, detail="Missing 'domain'")
    if not sheet_id:
        raise HTTPException(status_code=400, detail="sheet_id missing and SHEET_ID not set")

    # Call Hunter
    payload = _hunter_domain_search(domain, limit)
    rows = _map_domain_search_to_rows(payload, state_value, batch_name)

    # Prepare Sheets write
    headers = ["company_name","domain","email","position","country","state","batch_name"]

    client_local = get_client()
    ws = get_ws(client_local, sheet_id, worksheet, headers)
    values = [to_row_list(headers, r) for r in rows]
    if values:
        ws.append_rows(values, value_input_option="USER_ENTERED")

    return {
        "appended": len(values),
        "worksheet": worksheet,
        "sheet_id": sheet_id,
        "sample_row": rows[0] if rows else None,
    }
