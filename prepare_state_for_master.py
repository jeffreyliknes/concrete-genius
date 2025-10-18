#!/usr/bin/env python3
"""
prepare_state_for_master.py

Usage:
  python prepare_state_for_master.py \
      --fit data/outputs/IL_fit.csv \
      --contacts data/outputs/IL_contacts.csv \
      --state IL \
      --batch 2025-09-30_IL_v1 \
      -o data/outputs/IL_Verified_UNIFIED.csv

What it does:
1) Filters the FIT file to only keep relevant companies (ready-mix producers, concrete/cement/aggregate suppliers).
   - product_fit == 1
   - fit_score >= 2 (tweakable with --min_score)
   - entity_type in {producer, materials}  (contractors/directories are dropped by default)
   - Name/domain blacklist removes big-box/irrelevant (homedepot, walmart, lowes, acehardware, culvers, walgreens, menards, garden-center, etc.)
   - Positive keyword check on company_name or url for: ready mix, readymix, redi-mix, concrete, cement, aggregate, aggregates, batch, batching, plant, volumetric
2) Merges with contacts on 'domain' (inner join so you only keep rows you can actually email).
3) Ensures a 'verification_status' column (use existing if present in contacts; else 'unknown').
4) Writes a single unified CSV with columns aligned to your Google Sheet Master.
"""

import csv, re, argparse
from pathlib import Path

POSITIVE_PAT = re.compile(r"(ready[\s\-]?mix|readymix|redi[\s\-]?mix|concrete|cement|aggregate|aggregates|batch|batching|plant|volumetric)", re.I)
BLACKLIST_PAT = re.compile(r"(homedepot|walmart|lowes|acehardware|farmandfleet|walgreens|culvers|menards|paramountaurora|riveredge|garden[-\s]?center|paint store|sherwin|jclicht|budgetblinds|pharmacy|restaurant|runningcompany|greatescape|bestdumpster|epoxydepot|dumpster)", re.I)

KEEP_ENTITY = {"producer", "materials"}  # you can add "unknown" if you want to be more permissive

MASTER_HEADER = [
    "email","first_name","last_name","company","website","phone_primary","subject","email_body",
    "domain","tier","verification_status","contact_quality","signals","bouncer_status",
    "state","scrape_batch"
]

def read_csv(path):
    with open(path, newline='', encoding='utf-8') as f:
        return list(csv.DictReader(f))

def write_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=MASTER_HEADER)
        w.writeheader()
        w.writerows(rows)

def main():
    import sys
    if "--fit" not in sys.argv:
        print(__doc__)
        return

    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--fit", required=True)
    ap.add_argument("--contacts", required=True)
    ap.add_argument("--state", required=True)
    ap.add_argument("--batch", required=True)
    ap.add_argument("--min_score", type=int, default=2)
    ap.add_argument("-o", "--out", required=True)
    args = ap.parse_args()

    fit_rows = read_csv(args.fit)
    con_rows = read_csv(args.contacts)

    # Build domain -> contacts (prefer non-role email when multiple)
    by_domain = {}
    for r in con_rows:
        dom = (r.get("domain") or "").strip().lower()
        if not dom:
            continue
        email = (r.get("email") or "").strip()
        if dom not in by_domain:
            by_domain[dom] = r
        else:
            def is_role(e): 
                import re
                return bool(re.search(r"^(info|sales|contact|support|office|hello)@", e or "", re.I))
            if not is_role(email) and is_role(by_domain[dom].get("email")):
                by_domain[dom] = r

    # Filter FIT rows
    filtered = []
    for r in fit_rows:
        name = (r.get("company_name") or "")
        url = (r.get("final_url") or r.get("url") or "")
        dom = (r.get("domain") or "").strip().lower()
        etype = (r.get("entity_type") or "").strip().lower()
        try:
            pfit = int(r.get("product_fit") or 0)
        except:
            pfit = 0
        try:
            fscore = int(r.get("fit_score") or 0)
        except:
            fscore = 0

        if not dom:
            continue
        if dom in by_domain:  # only keep leads with a contact
            if pfit != 1: 
                continue
            if fscore < args.min_score:
                continue
            if etype and etype not in KEEP_ENTITY:
                continue
            if BLACKLIST_PAT.search(name) or BLACKLIST_PAT.search(url) or BLACKLIST_PAT.search(dom):
                continue
            if not (POSITIVE_PAT.search(name) or POSITIVE_PAT.search(url) or POSITIVE_PAT.search(dom)):
                continue
            filtered.append(r)

    # Merge with contacts and map to Master header
    out_rows = []
    for r in filtered:
        dom = (r.get("domain") or "").strip().lower()
        c = by_domain.get(dom, {})
        row = {
            "email": c.get("email",""),
            "first_name": c.get("first_name",""),
            "last_name": c.get("last_name",""),
            "company": r.get("company_name",""),
            "website": r.get("final_url") or r.get("url") or "",
            "phone_primary": c.get("phone_primary","") or c.get("phone",""),
            "subject": "",
            "email_body": "",
            "domain": dom,
            "tier": c.get("tier",""),
            "verification_status": c.get("verification_status","") or c.get("bouncer_status","") or "unknown",
            "contact_quality": c.get("contact_quality",""),
            "signals": r.get("fit_signals",""),
            "bouncer_status": c.get("bouncer_status",""),
            "state": args.state,
            "scrape_batch": args.batch,
        }
        out_rows.append(row)

    write_csv(args.out, out_rows)
    print(f"Wrote {len(out_rows)} rows to {args.out}")

if __name__ == "__main__":
    main()
