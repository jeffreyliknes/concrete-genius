#!/usr/bin/env python3
# Concrete Genius – Modular Runner (fit-first, then contacts)
# Usage:
#   1) Fit only:
#      python cg_runner_modular.py fit --in inputs/IL_raw.csv --out data/outputs/IL_fit.csv
#   2) Contacts for fits:
#      python cg_runner_modular.py contacts --in data/outputs/IL_fit.csv --out data/outputs/IL_contacts.csv
#   3) One-shot pipeline:
#      python cg_runner_modular.py pipeline --in inputs/IL_raw.csv --outdir data/outputs --state IL
#   4) Contacts + a domains list next to it (qualified only):
#      python cg_runner_modular.py contacts --in data/outputs/IL_fit.csv --out data/outputs/IL_contacts.csv \
#             --write-domains --domains-filter qualified_yes
#   5) Full pipeline that also emits STATE_domains.csv (e.g., TX_domains.csv):
#      python cg_runner_modular.py pipeline --in inputs/TX_raw.csv --outdir data/outputs --state TX \
#             --domains-filter missing_email
#   6) Full pipeline that emits both CSV and TXT domains:
#      python cg_runner_modular.py pipeline --in inputs/TX_raw.csv --outdir data/outputs --state TX \
#             --domains-filter all --domains-txt

import csv
import json
import re
import sys
import time
import random
import argparse
from dataclasses import dataclass, asdict
from typing import List, Dict, Set, Optional, Tuple
from urllib.parse import urlparse, urljoin, unquote, urlsplit, urlunsplit, parse_qsl, urlencode
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from datetime import datetime

import httpx
from selectolax.parser import HTMLParser
import tldextract
import phonenumbers

# Optional MX check
try:
    import dns.resolver
except Exception:
    dns = None

VERSION = "2.1.1"
USER_AGENT = "Mozilla/5.0 (compatible; CG-LeadsRunner/2.0; +https://example.com/bot)"
REQUEST_TIMEOUT = 15
REGION_DEFAULT = "US"

DEFAULT_PAGE_CONCURRENCY = 4
DEFAULT_SITE_CONCURRENCY = 1
DEFAULT_CHUNK_SIZE = 100
SLEEP_BETWEEN_SITES = (0.3, 0.9)

# Tracking params to strip when canonicalizing URLs
TRACKING_PARAMS = {
    "utm_source","utm_medium","utm_campaign","utm_term","utm_content","gclid","fbclid","msclkid","yclid","mc_cid","mc_eid"
}

# Directory/referral domains we don't want to treat as target companies
DIRECTORY_DOMAINS = {
    "facebook.com","m.facebook.com","business.facebook.com","linkedin.com","instagram.com","twitter.com","x.com",
    "yelp.com","yellowpages.com","superpages.com","mapquest.com","foursquare.com","angi.com","homeadvisor.com",
    "bbb.org","houzz.com","manta.com","thumbtack.com","porch.com","findglocal.com","indeed.com","glassdoor.com",
    "google.com","maps.google.com","nextdoor.com"
}

# Keywords for entity typing
PRODUCER_TOKENS = {
    "ready-mix","readymix","redi-mix","redimix","rmx","batch","batching","plant","transit mix","central mix",
    "volumetric","mobile mix","dispatch","yard","batch plant","concrete supplier","concrete delivery","nrmca","astm c94"
}
MATERIALS_TOKENS = {
    "aggregate","aggregates","quarry","pit","sand","gravel","stone","cement","slag","fly ash","admixture","pigment","materials","material"
}
CONTRACTOR_TOKENS = {
    "contractor","contractors","driveway","patio","sidewalk","flatwork","stamped","decorative","basement","foundation repair",
    "polish","polishing","epoxy","coating","resurfacing","coring","cutting","sawing","drilling","demo","demolition","pumping","pump"
}

# ---------- Fit heuristics ----------
READY_MIX_RX = re.compile(
    r"""(?xi)
    (
        ready[\s\-]?mix(?:ed)? |
        ready\s?mix\s?concrete |
        redi[\s\-]?mix |
        volumetric(?:[\s\-]?(mixer|truck))? |
        mobile\s?mix |
        central[\s\-]?mix |
        (?:batch|batching)\s?plant |
        concrete\s?(?:plant|delivery|producer|supply|supplier|materials?) |
        on[\-\s]?site\s?(?:concrete|mix(?:ing)?|pours?)
    )
    """
)

NEGATIVE_RX = re.compile(r"(?xi)\b("
    r"walmart|home\s?depot|lowe'?s|menards|ace\s?hardware|walgreens|cvs|"
    r"paint|pharmacy|restaurant|custard|pub|pizza|grill|cafe|"
    r"landscap(ing|e)|lawn|dumpster|disposal|recycling|epoxy|floor(ing)?|"
    r"hvac|heating|cooling|roof|meetup|running\s+company|academy|school|church|"
    r"habitat\s+for\s+humanity|restore|thrift|donation|goodwill|nonprofit|blinds|shades|curtains"
r")\b")

ALLOWLIST_NAMES = {
    "ozinga", "prairie material", "oremus", "welsch ready mix",
    "capitol ready-mix", "all american ready mix", "naperville ready mix",
    "a&l's construction and redi-mix", "cci redi-mix"
}

POSITIVE_TOKENS = {
    "ready", "readymix", "ready-mix", "redi-mix", "redimix", "rmx",
    "concrete", "cement", "aggregate", "aggregates",
    "batch", "batching", "plant", "materials", "supplier", "supply",
    "producer", "delivery", "mix", "onsite", "on-site", "volumetric",
    "mobile", "mobile mix", "transit", "transit mix", "central mix",
    # contractors / coring / pumping
    "contractor", "concrete contractor", "placement", "paving", "flatwork",
    "coring", "cutting", "sawing", "drilling", "demo", "demolition",
    "pump", "pumping"
}

NEGATIVE_TOKENS = {
    "blinds", "shades", "curtains", "window", "window treatments",
    "restaurant", "custard", "pub", "pizza", "grill", "cafe",
    "pharmacy", "drugstore",
    "paint", "epoxy", "flooring", "polyaspartic",
    "landscape", "landscaping", "lawn", "garden",
    "roof", "roofing", "hvac", "heating", "cooling",
    "dumpster", "disposal", "recycling", "thrift", "restore", "nonprofit"
}

TITLE_HINTS_POS = re.compile(
    r"(?i)(ready[-\s]?mix|redi[-\s]?mix|volumetric|transit\s*mix|central\s*mix|"
    r"concrete\s+(supplier|delivery|plant|materials?|producer|contractor)|"
    r"concrete\s+(cutting|coring|sawing|drilling|pumping))"
)
TITLE_HINTS_NEG = re.compile(r"(?i)(blinds|window\s+treatments|restaurant|pharmacy|paint|roofing|landscap|flooring|epoxy)")

# Location and ordering hints
LOCATION_HINTS = re.compile(r"(?i)\b(location|locations|service\s*area|areas\s*we\s*serve|cities\s*we\s*serve|orlando|miami|tampa|jacksonville|st\.?\s*petersburg|ft\.?\s*lauderdale|west\s*palm|ft\.?\s*myers)\b")
ORDER_HINTS = re.compile(r"(?i)\b(order|place\s+an\s+order|dispatch|delivery|deliveries|schedule\s+a\s*pour|request\s+a\s*quote)\b")

# ---------- Contacts heuristics ----------
ROLE_EMAILS = {"info", "sales", "office", "contact", "admin", "support", "hello", "enquiries", "service"}
MAX_EMAILS_PER_DOMAIN = 3

EMAIL_RAW = re.compile(r'[\w\.-]+@[\w\.-]+\.\w+', re.I)
EMAIL_OBF = [
    (re.compile(r'\s*\[\s*at\s*\]\s*', re.I), '@'),
    (re.compile(r'\s*\(\s*at\s*\)\s*', re.I), '@'),
    (re.compile(r'\s+AT\s+', re.I), '@'),
    (re.compile(r'\s*\[\s*dot\s*\]\s*', re.I), '.'),
    (re.compile(r'\s*\(\s*dot\s*\)\s*', re.I), '.'),
    (re.compile(r'\s+DOT\s+', re.I), '.'),
]
EMAIL_VERSIONish = re.compile(r"\d+\.\d+(?:\.\d+)?")
VALID_TLD = re.compile(r"^[A-Za-z]{2,24}$")

PHONE_RAW = re.compile(r'\+?\d[\d\-\.\s\(\)]{7,}')
TOLLFREE_NPAs = {"800", "888", "877", "866", "855", "844", "833", "822"}
BAD_PHONE = re.compile(r"\+1(?:000|111|222|333|444|555|666|777|888|999)\d{7}")

CANDIDATE_PATHS_FIT = ["", "/", "about", "services", "ready-mix", "concrete", "products"]
CANDIDATE_PATHS_CONTACTS = ["", "contact", "contact-us", "about", "team", "services", "locations", "ready-mix", "concrete", "privacy", "terms", "sitemap.xml"]

# ============================ Utils ============================

def log(msg: str):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}")

def normalize_url(u: str) -> str:
    u = (u or "").strip()
    if not u:
        return ""
    if not u.startswith(("http://", "https://")):
        u = "https://" + u
    return u

def canonicalize_url(u: str) -> str:
    """
    Normalize URL by stripping common tracking parameters and fragments.
    """
    try:
        s = urlsplit(u)
        # drop fragment
        fragment = ""
        # remove tracking params
        q = [(k, v) for (k, v) in parse_qsl(s.query, keep_blank_values=False) if k.lower() not in TRACKING_PARAMS]
        query = urlencode(q)
        # normalize scheme/host casing
        scheme = (s.scheme or "https").lower()
        netloc = s.netloc.lower()
        # strip trailing slash on path (except root)
        path = s.path or "/"
        if len(path) > 1 and path.endswith("/"):
            path = path[:-1]
        return urlunsplit((scheme, netloc, path, query, fragment))
    except Exception:
        return u

def domain_from_url(u: str) -> str:
    ext = tldextract.extract(u)
    return ".".join(p for p in [ext.domain, ext.suffix] if p)

def final_url_and_domain(start_url: str) -> Tuple[str, str]:
    url = normalize_url(start_url)
    try:
        with httpx.Client(follow_redirects=True, timeout=REQUEST_TIMEOUT, headers={"User-Agent": USER_AGENT}) as client:
            r = client.get(url)
            final = canonicalize_url(str(r.url))
            return final, domain_from_url(final)
    except Exception:
        parsed = urlparse(url)
        base = f"{parsed.scheme or 'https'}://{parsed.netloc}{parsed.path or ''}"
        final = canonicalize_url(base)
        return final, domain_from_url(final)

def fetch(url: str) -> Optional[str]:
    try:
        with httpx.Client(follow_redirects=True, timeout=REQUEST_TIMEOUT, headers={"User-Agent": USER_AGENT}) as client:
            r = client.get(url)
            if r.status_code < 400 and "text/html" in r.headers.get("content-type", ""):
                return r.text
    except Exception:
        return None
    return None

def fetch_many(urls: List[str], concurrency: int) -> Dict[str, Optional[str]]:
    results: Dict[str, Optional[str]] = {u: None for u in urls}
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        future_map = {ex.submit(fetch, u): u for u in urls}
        for fut in as_completed(future_map):
            u = future_map[fut]
            try:
                results[u] = fut.result()
            except Exception:
                results[u] = None
    return results

def candidate_urls(base_url: str, paths: List[str]) -> List[str]:
    base = normalize_url(base_url)
    urls = []
    for p in paths:
        if p and not p.startswith('/'):
            urls.append(urljoin(base, '/' + p))
        else:
            urls.append(urljoin(base, p or '/'))
    return urls

def _domain_tokens(u_or_domain: str) -> Set[str]:
    ext = tldextract.extract(u_or_domain)
    parts = []
    for chunk in filter(None, [ext.subdomain, ext.domain]):
        parts.extend(re.split(r"[-\.]", chunk))
    return {p.lower() for p in parts if p}

def _visible_text(html: str, limit: int = 20000) -> str:
    try:
        doc = HTMLParser(html)
        title = doc.css_first("title").text().strip() if doc.css_first("title") else ""
        mdesc = doc.css_first('meta[name="description"]').attributes.get("content", "").strip() if doc.css_first('meta[name="description"]') else ""
        heads = " ".join([h.text(strip=True) for h in doc.css("h1, h2")][:8])
        body = doc.body.text(separator=" ", strip=True) if doc.body else doc.text()
        return " ".join([title, mdesc, heads, body])[:limit]
    except Exception:
        return (html or "")[:limit]

def classify_entity(company_name: str, url: str, page_html_map: Dict[str, Optional[str]]) -> str:
    """
    Return one of: 'producer', 'materials', 'contractor', 'directory', 'unknown'
    """
    dom = domain_from_url(url)
    if dom in DIRECTORY_DOMAINS:
        return "directory"

    tokens = set()
    dom_tokens = _domain_tokens(url)
    tokens |= dom_tokens
    tokens |= set(re.split(r"[\s\-&]+", (company_name or "").lower()))

    def text_hits(words: Set[str]) -> int:
        hits = 0
        for _, html in page_html_map.items():
            if not html:
                continue
            txt = _visible_text(html)
            for w in words:
                if re.search(rf"(?i)\b{re.escape(w)}\b", txt):
                    hits += 1
        return hits

    # Score buckets
    prod_score = 0
    mat_score = 0
    con_score = 0

    # Small base boost for domains that include "concrete"
    if "concrete" in dom_tokens:
        prod_score += 1

    if any(t in tokens for t in PRODUCER_TOKENS) or READY_MIX_RX.search(" ".join(tokens) or ""):
        prod_score += 1
    prod_score += min(3, text_hits(PRODUCER_TOKENS))
    mat_score += min(3, text_hits(MATERIALS_TOKENS))
    con_score += min(3, text_hits(CONTRACTOR_TOKENS))

    # Local/location pages that still imply production/delivery
    for _, html in page_html_map.items():
        if not html:
            continue
        txt = _visible_text(html)
        if "concrete" in dom_tokens and (LOCATION_HINTS.search(txt) or ORDER_HINTS.search(txt)):
            prod_score += 1
            break

    # Decide by highest score, break ties by READY_MIX_RX
    if prod_score >= max(mat_score, con_score) and prod_score > 0:
        return "producer"
    if mat_score >= max(prod_score, con_score) and mat_score > 0:
        return "materials"
    if con_score > 0:
        return "contractor"

    return "unknown"

# ============================ Fit scoring ============================

def compute_fit_score(company_name: str, url: str, page_html_map: Dict[str, Optional[str]]) -> Tuple[int, List[str]]:
    score = 0
    reasons: List[str] = []
    # tokens from domain + company
    tokens = set()
    dom_tokens = _domain_tokens(url)
    tokens |= dom_tokens
    tokens |= set(re.split(r"[\s\-&]+", (company_name or "").lower()))
    if any(t in tokens for t in POSITIVE_TOKENS):
        score += 1
        reasons.append("token:+")
    if any(t in tokens for t in NEGATIVE_TOKENS):
        score -= 1               # softened
        reasons.append("token:-")
    # domain token booster
    if "concrete" in dom_tokens:
        score += 1
        reasons.append("domain:concrete")
    # page-level signals
    for _, html in page_html_map.items():
        if not html:
            continue
        text = _visible_text(html)
        if TITLE_HINTS_POS.search(text):
            score += 2
            reasons.append("title:+")
        if TITLE_HINTS_NEG.search(text):
            score -= 1
            reasons.append("title:-")
        pos_hits = len(READY_MIX_RX.findall(text))
        if pos_hits:
            score += min(2, pos_hits)
            reasons.append(f"kw:+{pos_hits}")
        neg_hits = len(NEGATIVE_RX.findall(text))
        if neg_hits:
            score -= min(1, neg_hits)
            reasons.append(f"kw:-{neg_hits}")
        # Localpage/ordering hint
        if "concrete" in dom_tokens and (LOCATION_HINTS.search(text) or ORDER_HINTS.search(text)):
            score += 2
            reasons.append("localpage:+")
    # allowlist bump
    n = (company_name or "").lower()
    if any(a in n for a in ALLOWLIST_NAMES):
        score += 5
        reasons.append("allowlist:+")
    return score, reasons

def decide_product_fit(company_name: str, url: str, page_html_map: Dict[str, Optional[str]], threshold: int = 1) -> Tuple[str, int, str]:
    score, reasons = compute_fit_score(company_name, url, page_html_map)
    pf = "1" if score >= threshold else "0"
    return pf, score, "|".join(reasons)

# ============================ Contact extraction ============================

def deobfuscate(text: str) -> str:
    s = unquote(text or "").replace('&#64;', '@').replace('\\u0040', '@')
    for pat, repl in EMAIL_OBF:
        s = pat.sub(repl, s)
    return s

def is_valid_email(e: str) -> bool:
    try:
        if not e or "@" not in e:
            return False
        local, domain = e.split("@", 1)
        if not local or not domain or "." not in domain:
            return False
        if EMAIL_VERSIONish.search(local) or EMAIL_VERSIONish.search(domain):
            return False
        tld = domain.rsplit(".", 1)[-1]
        if not VALID_TLD.match(tld):
            return False
        if len(local) < 2:
            return False
        return True
    except Exception:
        return False

def extract_emails(html: str) -> Set[str]:
    text = deobfuscate(html)
    emails = set(EMAIL_RAW.findall(text))
    try:
        doc = HTMLParser(html)
        for a in doc.css('a[href^="mailto:"]'):
            href = a.attributes.get('href', '')
            e = deobfuscate(href)[7:].split('?')[0]
            if re.search(EMAIL_RAW, e):
                emails.add(e)
    except Exception:
        pass
    return {e.lower() for e in emails if is_valid_email(e)}

def extract_phones(html: str, region: str = REGION_DEFAULT) -> Set[str]:
    phones = set()
    for raw in PHONE_RAW.findall(html or ""):
        try:
            num = phonenumbers.parse(raw, region)
            if phonenumbers.is_possible_number(num):
                phones.add(phonenumbers.format_number(num, phonenumbers.PhoneNumberFormat.E164))
        except Exception:
            pass
    try:
        doc = HTMLParser(html or "")
        for node in doc.css('script[type="application/ld+json"]'):
            try:
                data = json.loads(node.text())
                blobs = data if isinstance(data, list) else [data]
                for b in blobs:
                    t = b.get('telephone')
                    if t:
                        try:
                            num = phonenumbers.parse(str(t), region)
                            if phonenumbers.is_possible_number(num):
                                phones.add(phonenumbers.format_number(num, phonenumbers.PhoneNumberFormat.E164))
                        except Exception:
                            pass
            except Exception:
                pass
    except Exception:
        pass
    return phones

def select_best_phone(phones: Set[str]) -> str:
    if not phones:
        return ""
    cleaned = []
    for p in phones:
        if not p.startswith("+1"):
            prio = 2
        else:
            if BAD_PHONE.match(p):
                continue
            npa = p[2:5]
            prio = 1 if npa not in TOLLFREE_NPAs else 3
        cleaned.append((prio, p))
    if not cleaned:
        return ""
    cleaned.sort()
    return cleaned[0][1]

def mx_present(domain: str) -> str:
    if not domain:
        return "unknown"
    if dns is None:
        return "unknown"
    try:
        resolver = dns.resolver.Resolver()
        resolver.lifetime = 3.0
        resolver.timeout = 2.0
        answers = resolver.resolve(domain, 'MX')
        return "mx_present" if answers else "no_mx"
    except Exception:
        return "no_mx"

def pick_best_emails(domain: str, emails: Set[str]) -> List[str]:
    valid = {e.lower() for e in emails if is_valid_email(e)}
    if not valid:
        return []
    domain_emails = [e for e in valid if domain and e.endswith("@" + domain)]
    ext_emails = [e for e in valid if e not in domain_emails]
    def score(e: str):
        local = e.split("@")[0]
        role = 1 if local in ROLE_EMAILS else 0
        return (0 if role == 0 else 1, len(local))
    domain_emails.sort(key=score)
    ext_emails.sort(key=score)
    return (domain_emails + ext_emails)[:MAX_EMAILS_PER_DOMAIN]

# ============================ Data models ============================

@dataclass
class FitRow:
    company_name: str
    url: str
    final_url: str
    domain: str
    product_fit: str
    fit_score: int
    fit_signals: str
    entity_type: str

@dataclass
class ContactRow:
    company_name: str
    url: str
    final_url: str
    domain: str
    product_fit: str
    fit_score: int
    fit_signals: str
    entity_type: str
    email_final: str
    email_source: str
    verification_status: str
    phone: str
    source_url: str
    reason: str
    qualified: str
    score: int

# ============================ Domains export ============================

def write_domains_from_contacts(contacts_csv: str, out_csv: str, filter_mode: str = "all") -> int:
    """
    Create a simple domains CSV from a contacts CSV.
    filter_mode:
        - "all": include all unique domains
        - "qualified_yes": include only rows where qualified == "yes"
        - "missing_email": include only rows where email_final is blank
    Returns number of domains written.
    """
    import csv
    seen = set()
    rows = []
    with open(contacts_csv, newline='', encoding='utf-8') as f:
        r = csv.DictReader(f)
        for row in r:
            dom = (row.get("domain") or "").strip()
            if not dom:
                continue
            if filter_mode == "qualified_yes" and (row.get("qualified") or "").strip().lower() != "yes":
                continue
            if filter_mode == "missing_email" and (row.get("email_final") or "").strip() != "":
                continue
            if dom not in seen:
                seen.add(dom)
                rows.append({"domain": dom})
    with open(out_csv, "w", newline='', encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["domain"])
        w.writeheader()
        for row in rows:
            w.writerow(row)
    log(f"Domains written → {out_csv} ({len(rows)} unique)")
    return len(rows)


# Write a plain text list of domains, one per line, from a domains CSV.
def write_domains_txt(domains_csv: str, txt_out: str) -> int:
    count = 0
    with open(domains_csv, newline='', encoding='utf-8') as f, open(txt_out, 'w', encoding='utf-8') as out:
        r = csv.DictReader(f)
        for row in r:
            dom = (row.get('domain') or '').strip()
            if dom:
                out.write(dom + '\n')
                count += 1
    log(f"Domains TXT written → {txt_out} ({count} lines)")
    return count

# ============================ Stage 1: FIT ============================

def fit_scan(company: str, start_url: str, page_concurrency: int) -> FitRow:
    final, domain = final_url_and_domain(start_url)
    pages = candidate_urls(final, CANDIDATE_PATHS_FIT)
    page_html_map = fetch_many(pages, page_concurrency)
    pf, score, reason = decide_product_fit(company, final, page_html_map, threshold=1)
    ent = classify_entity(company, final, page_html_map)
    return FitRow(
        company_name=company, url=start_url, final_url=final, domain=domain,
        product_fit=pf, fit_score=score, fit_signals=f"fit_score={score};signals={reason}",
        entity_type=ent
    )

def run_fit(input_csv: str, output_csv: str, offset: int, limit: Optional[int],
            site_concurrency: int, page_concurrency: int) -> None:
    prospects: List[Tuple[str, str]] = []
    with open(input_csv, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            c = (row.get("company_name") or "").strip()
            u = (row.get("url") or "").strip()
            if u:
                prospects.append((c, u))
    if offset: prospects = prospects[offset:]
    if limit is not None: prospects = prospects[:limit]

    out_fields = ["company_name","url","final_url","domain","product_fit","fit_score","fit_signals","entity_type"]
    with open(output_csv, "w", newline='', encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=out_fields)
        w.writeheader()
        if site_concurrency > 1:
            with ThreadPoolExecutor(max_workers=site_concurrency) as ex:
                futures = [ex.submit(fit_scan, c, u, page_concurrency) for (c, u) in prospects]
                for fut in as_completed(futures):
                    try:
                        w.writerow(asdict(fut.result()))
                    except Exception:
                        pass
        else:
            for (c, u) in prospects:
                try:
                    row = fit_scan(c, u, page_concurrency)
                    w.writerow(asdict(row))
                except Exception:
                    pass
                time.sleep(random.uniform(*SLEEP_BETWEEN_SITES))
    log(f"Fit written → {output_csv}")

# ============================ Stage 2: CONTACTS ============================

def contact_scan(fit: FitRow, page_concurrency: int) -> ContactRow:
    final, domain = fit.final_url, fit.domain
    pages = candidate_urls(final, CANDIDATE_PATHS_CONTACTS)
    page_html_map = fetch_many(pages, page_concurrency)

    collected_emails: Dict[str, str] = {}
    collected_phones: Set[str] = set()
    for p, html in page_html_map.items():
        if not html:
            continue
        for e in extract_emails(html):
            collected_emails.setdefault(e, p)
        collected_phones |= extract_phones(html)

    best_emails = pick_best_emails(domain, set(collected_emails.keys()))
    mx_status = mx_present(domain)
    phone = select_best_phone(collected_phones)

    # choose one email if available; else blank (we still keep the row)
    email_final = best_emails[0] if best_emails else ""
    email_source = "mailto/raw/decoded" if best_emails else ""
    source_url = collected_emails.get(email_final, final) if email_final else final

    # confidence/qualified rough rule
    local = (email_final.split("@")[0] if email_final else "")
    role = (local in ROLE_EMAILS) if local else False
    conf = 90 if (email_final and not role) else (70 if email_final else 60)
    qualified = "yes" if email_final and not role else ("maybe" if (email_final or phone) else "maybe")

    return ContactRow(
        company_name=fit.company_name, url=fit.url, final_url=final, domain=domain,
        product_fit=fit.product_fit, fit_score=fit.fit_score, fit_signals=fit.fit_signals,
        entity_type=fit.entity_type,
        email_final=email_final, email_source=email_source, verification_status=mx_status,
        phone=phone, source_url=source_url, reason=("contacts" if email_final or phone else "contacts:missing"),
        qualified=qualified, score=conf
    )

def run_contacts(fit_csv: str, output_csv: str, page_concurrency: int,
                 site_concurrency: int, min_fit_score: int = 3, keep_entities: Optional[List[str]] = None,
                 domains_out: Optional[str] = None, domains_filter: str = "all",
                 domains_txt_out: Optional[str] = None) -> None:
    if keep_entities is None:
        keep_entities = ["producer"]

    fits_raw: List[FitRow] = []
    with open(fit_csv, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            fs = int(row.get("fit_score") or 0)
            if (row.get("product_fit") or "0") == "1" and fs >= min_fit_score:
                ent = row.get("entity_type","unknown")
                if ent not in keep_entities:
                    continue
                fits_raw.append(FitRow(
                    company_name=row["company_name"], url=row["url"],
                    final_url=row.get("final_url",""), domain=row.get("domain",""),
                    product_fit=row.get("product_fit","0"),
                    fit_score=fs,
                    fit_signals=row.get("fit_signals",""),
                    entity_type=ent
                ))

    # Deduplicate by domain, keep highest fit_score
    best_by_domain: Dict[str, FitRow] = {}
    for fr in fits_raw:
        d = fr.domain or domain_from_url(fr.final_url)
        if d not in best_by_domain or fr.fit_score > best_by_domain[d].fit_score:
            best_by_domain[d] = fr
    fits = list(best_by_domain.values())

    out_fields = ["company_name","url","final_url","domain","product_fit","fit_score","fit_signals","entity_type","email_final","email_source","verification_status","phone","source_url","reason","qualified","score"]
    with open(output_csv, "w", newline='', encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=out_fields)
        w.writeheader()
        if site_concurrency > 1:
            with ThreadPoolExecutor(max_workers=site_concurrency) as ex:
                futures = [ex.submit(contact_scan, fr, page_concurrency) for fr in fits]
                for fut in as_completed(futures):
                    try:
                        w.writerow(asdict(fut.result()))
                    except Exception:
                        pass
        else:
            for fr in fits:
                try:
                    w.writerow(asdict(contact_scan(fr, page_concurrency)))
                except Exception:
                    pass
                time.sleep(random.uniform(*SLEEP_BETWEEN_SITES))
    log(f"Contacts written → {output_csv}")

    if domains_out:
        try:
            write_domains_from_contacts(output_csv, domains_out, filter_mode=domains_filter)
        except Exception as e:
            log(f"Domains export failed: {e}")

    if domains_out and domains_txt_out:
        try:
            write_domains_txt(domains_out, domains_txt_out)
        except Exception as e:
            log(f"Domains TXT export failed: {e}")

def resolve_input_path(pth: str) -> str:
    """
    Return an existing path for the provided input CSV.
    Tries in order:
      1) Given path (expanded)
      2) Path relative to this script's directory
      3) Case-insensitive match in the same directory as the given path
      4) Case-insensitive match inside ./inputs next to this script
      5) **Recursive** case-insensitive search under project root (script dir and CWD)
    Raises FileNotFoundError with a helpful message if nothing is found.
    """
    from pathlib import Path

    p = Path(pth).expanduser()
    if p.is_file():
        return str(p.resolve())

    here = Path(__file__).parent.resolve()

    # 2) try relative to script directory
    cand = (here / p).resolve()
    if cand.is_file():
        return str(cand)

    # where to look for case-insensitive matches
    search_dirs = []
    if p.parent and str(p.parent) not in ("", "."):
        search_dirs.append(Path(p.parent))
    search_dirs.append(here / "inputs")

    target_name = p.name.lower()
    suggestions = []

    # 3 & 4) case-insensitive scan in the candidate folders (non-recursive)
    for d in search_dirs:
        d = Path(d).resolve()
        if not d.exists():
            continue
        for f in d.glob("*.csv"):
            try:
                if f.name.lower() == target_name:
                    return str(f.resolve())
                suggestions.append(str(f.resolve()))
            except Exception:
                continue

    # 5) recursive project-wide fallback (script dir + CWD)
    recursive_roots = {here, Path.cwd().resolve()}
    for root in recursive_roots:
        if not root.exists():
            continue
        try:
            for f in root.rglob("*.csv"):
                fn = f.name.lower()
                if fn == target_name:
                    return str(f.resolve())
                # collect a few nearby options for the error message
                if len(suggestions) < 50:
                    suggestions.append(str(f.resolve()))
        except Exception:
            pass

    msg_lines = [
        f"Input CSV not found: {pth}",
        "Tried:",
        f"  - {p.resolve()}",
        f"  - {cand}",
        "Also searched (case-insensitive) in:",
        *[f"  - {str(Path(d).resolve())}" for d in search_dirs],
        "And recursively scanned under:",
        *[f"  - {str(r)}" for r in sorted(recursive_roots)],
    ]
    if suggestions:
        msg_lines.append("Nearby CSVs I can see:")
        for s in suggestions[:50]:
            msg_lines.append(f"  - {s}")
    raise FileNotFoundError("\n".join(msg_lines))

# ============================ Orchestrator ============================

def run_pipeline(state: str, in_csv: str, outdir: str,
                 site_concurrency: int, page_concurrency: int,
                 domains_filter: str = "all", no_domains: bool = False,
                 domains_txt: bool = False) -> None:
    outdir_path = Path(outdir); outdir_path.mkdir(parents=True, exist_ok=True)
    try:
        in_csv_resolved = resolve_input_path(in_csv)
    except FileNotFoundError as e:
        log(str(e))
        sys.exit(1)

    fit_out = outdir_path / f"{state.upper()}_fit.csv"
    contacts_out = outdir_path / f"{state.upper()}_contacts.csv"

    log(f"Using input: {in_csv_resolved}")
    log(f"Writing fit → {fit_out}")
    run_fit(in_csv_resolved, str(fit_out), offset=0, limit=None,
            site_concurrency=site_concurrency, page_concurrency=page_concurrency)

    log(f"Writing contacts → {contacts_out}")
    run_contacts(str(fit_out), str(contacts_out),
                 page_concurrency=page_concurrency, site_concurrency=site_concurrency,
                 min_fit_score=3, keep_entities=["producer"])
    if not no_domains:
        domains_csv = outdir_path / f"{state.upper()}_domains.csv"
        try:
            write_domains_from_contacts(str(contacts_out), str(domains_csv), filter_mode=domains_filter)
        except Exception as e:
            log(f"Domains export failed: {e}")
        if domains_txt:
            try:
                write_domains_txt(str(domains_csv), str(outdir_path / f"{state.upper()}_domains.txt"))
            except Exception as e:
                log(f"Domains TXT export failed: {e}")
    log("Pipeline complete.")

# ============================ CLI ============================

if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=f"CG Modular Runner v{VERSION} (fit-first, then contacts)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p1 = sub.add_parser("fit", help="Stage 1: product-fit only")
    p1.add_argument("--in", dest="in_csv", required=True)
    p1.add_argument("--out", dest="out_csv", required=True)
    p1.add_argument("--offset", type=int, default=0)
    p1.add_argument("--limit", type=int, default=None)
    p1.add_argument("--site-concurrency", type=int, default=DEFAULT_SITE_CONCURRENCY)
    p1.add_argument("--page-concurrency", type=int, default=DEFAULT_PAGE_CONCURRENCY)

    p2 = sub.add_parser("contacts", help="Stage 2: contacts for fits-only (keeps rows even if no contact found)")
    p2.add_argument("--in", dest="fit_csv", required=True)
    p2.add_argument("--out", dest="out_csv", required=True)
    p2.add_argument("--min-fit-score", type=int, default=1)
    p2.add_argument("--site-concurrency", type=int, default=DEFAULT_SITE_CONCURRENCY)
    p2.add_argument("--page-concurrency", type=int, default=DEFAULT_PAGE_CONCURRENCY)
    p2.add_argument("--keep-entities", type=str, default="producer",
                    help="Comma-separated list of entity types to keep (producer,materials,contractor,directory,unknown)")
    p2.add_argument("--domains-out", dest="domains_out", default=None,
                    help="Optional path to write a domains CSV derived from the contacts output.")
    p2.add_argument("--domains-filter", dest="domains_filter", default="all",
                    choices=["all", "qualified_yes", "missing_email"],
                    help="Filter for which domains to include when writing --domains-out.")
    p2.add_argument("--write-domains", dest="write_domains", action="store_true",
                    help="If set and --domains-out not provided, writes a sibling *_domains.csv next to the contacts file.")
    p2.add_argument("--domains-txt-out", dest="domains_txt_out", default=None,
                    help="Optional path to also write a plain .txt with one domain per line (requires --domains-out or --write-domains).")

    p3 = sub.add_parser("pipeline", help="Run both stages")
    p3.add_argument("--state", required=True)
    p3.add_argument("--in", dest="in_csv", required=True)
    p3.add_argument("--outdir", default="data/outputs")
    p3.add_argument("--site-concurrency", type=int, default=DEFAULT_SITE_CONCURRENCY)
    p3.add_argument("--page-concurrency", type=int, default=DEFAULT_PAGE_CONCURRENCY)
    p3.add_argument("--domains-filter", dest="domains_filter", default="all",
                    choices=["all", "qualified_yes", "missing_email"],
                    help="Filter for which domains to include in the automatic STATE_domains.csv file.")
    p3.add_argument("--no-domains", dest="no_domains", action="store_true",
                    help="Disable writing STATE_domains.csv during pipeline.")
    p3.add_argument("--domains-txt", dest="domains_txt", action="store_true",
                    help="Also write STATE_domains.txt (one domain per line) alongside the CSV during pipeline.")

    args = ap.parse_args()
    log(f"CG Modular {VERSION} – fit-first enabled (min_fit_score=3 for pipeline; keep_entities=producer).")

    if args.cmd == "fit":
        run_fit(args.in_csv, args.out_csv, args.offset, args.limit,
                args.site_concurrency, args.page_concurrency)
    elif args.cmd == "contacts":
        domains_out = args.domains_out
        if args.write_domains and not domains_out:
            out_path = Path(args.out_csv)
            domains_out = str(out_path.with_name(out_path.stem.replace("_contacts", "_domains") + ".csv"))
        run_contacts(args.fit_csv, args.out_csv,
                     page_concurrency=args.page_concurrency,
                     site_concurrency=args.site_concurrency,
                     min_fit_score=args.min_fit_score,
                     keep_entities=[s.strip() for s in (args.keep_entities or '').split(',') if s.strip()],
                     domains_out=domains_out,
                     domains_filter=args.domains_filter,
                     domains_txt_out=args.domains_txt_out)
    else:
        run_pipeline(args.state, args.in_csv, args.outdir,
                     site_concurrency=args.site_concurrency,
                     page_concurrency=args.page_concurrency,
                     domains_filter=args.domains_filter,
                     no_domains=args.no_domains,
                     domains_txt=args.domains_txt)