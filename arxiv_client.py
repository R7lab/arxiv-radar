"""Pure-stdlib arXiv Research Papers, Code Links & Crossref Citations Client.

Zero external dependencies (Python 3.12+ standard library only:
``urllib.request``, ``xml.etree.ElementTree``, ``re``, ``concurrent.futures``).

Supports 3 high-value modes inside a tiny (<50 MB) memory footprint:
  1. search          : Keyword, phrase, category, author & code-only arXiv Atom API search
  2. category_latest : Daily/latest submission radar across one or more arXiv categories
  3. paper_ids       : Exact arXiv paper ID or URL lookup with full enrichment

Enrichments (100% pure HTTP, zero browser, zero API key):
  - Automatic GitHub, HuggingFace, GitLab/Kaggle/Colab & project website URL extraction
  - Direct HTTPS abstractUrl, pdfUrl, and HTML5 full-paper htmlUrl
  - Comment parsing: pageCount, figureCount, tableCount & venueHint (NeurIPS/ICLR/ICML/etc.)
  - Optional Crossref REST API citation count & publisher lookup for DOI papers
  - Polite 3.1s pacing between paginated arXiv Atom API requests
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import re
import time
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zlib

ARXIV_API_URL = "https://export.arxiv.org/api/query"
CROSSREF_API_BASE = "https://api.crossref.org/works"

ARXIV_USER_AGENT = (
    "R7Lab-arXiv-Radar/1.0 (+https://r7ai.xyz/arxiv; https://github.com/R7lab/arxiv-radar)"
)
CROSSREF_USER_AGENT = (
    "R7Lab-arXiv-Radar/1.0 (https://r7ai.xyz/arxiv; mailto:ops@r7ai.xyz)"
)

ATOM_NS = "http://www.w3.org/2005/Atom"
ARXIV_NS = "http://arxiv.org/schemas/atom"
OPENSEARCH_NS = "http://a9.com/-/spec/opensearch/1.1/"
XML_NS = {
    "atom": ATOM_NS,
    "arxiv": ARXIV_NS,
    "os": OPENSEARCH_NS,
}

VALID_MODES = ("search", "category_latest", "paper_ids")
VALID_SEARCH_FIELDS = ("all", "ti", "abs", "au")
VALID_SORT_BY = ("submittedDate", "relevance", "lastUpdatedDate")
VALID_SORT_ORDER = ("descending", "ascending")

MIN_MAX_ITEMS = 1
MAX_MAX_ITEMS = 1000
MIN_CONCURRENCY = 1
MAX_CONCURRENCY = 15

ARXIV_MAX_PAGE_SIZE = 100
ARXIV_ID_BATCH_SIZE = 50
DEFAULT_PAGE_DELAY_SECS = 3.1
DEFAULT_HTTP_TIMEOUT_S = 20.0
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})

# Injectable HTTP GET callable: (url, params, headers, timeout_s) -> (status, body_text, resp_headers)
HttpGetResult = tuple[int, str, dict[str, str]]
HttpGetter = Callable[[str, dict[str, Any] | None, dict[str, str], float], HttpGetResult]
SleepFn = Callable[[float], None]

# New-style (YYMM.NNNNN[vN]) and old-style (archive[.sub]/YYMMNNN[vN]) arXiv IDs.
NEW_ARXIV_ID_RE = re.compile(r"^(\d{4}\.\d{4,5})(?:v(\d+))?$", re.IGNORECASE)
OLD_ARXIV_ID_RE = re.compile(
    r"^([a-z-]+(?:\.[a-z-]+)?/\d{7})(?:v(\d+))?$",
    re.IGNORECASE,
)
ARXIV_URL_PATH_RE = re.compile(
    r"/(?:abs|pdf|html|src|e-print|format|ps|dvi)/(.+?)(?:\.pdf|\.tar\.gz)?/?$",
    re.IGNORECASE,
)
CATEGORY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9\-.*]*$")
EXPLICIT_ARXIV_FIELD_RE = re.compile(
    r"(?:^|[\s(])(?:all|ti|au|abs|co|jr|cat|rn|id|submittedDate):",
    re.IGNORECASE,
)
QUERY_TOKEN_RE = re.compile(r'"[^"]*"|\S+')

# URL and DOI extraction regexes.
HTTP_URL_RE = re.compile(r"https?://[^\s<>\"'{}|\\^`]+", re.IGNORECASE)
BARE_CODE_URL_RE = re.compile(
    r"(?<![/@\w])((?:www\.)?(?:github\.com|huggingface\.co|hf\.co|gitlab\.com|"
    r"bitbucket\.org|codeberg\.org|paperswithcode\.com)/[A-Za-z0-9._\-/%#?=&+]+)",
    re.IGNORECASE,
)
DOI_RE = re.compile(r"\b(10\.\d{4,9}/[^\s,;\"'<>()\[\]]+)", re.IGNORECASE)

GITHUB_HOSTS = frozenset({"github.com", "www.github.com"})
HUGGINGFACE_HOSTS = frozenset({"huggingface.co", "www.huggingface.co", "hf.co", "www.hf.co"})
OTHER_CODE_HOSTS = frozenset(
    {
        "gitlab.com",
        "www.gitlab.com",
        "bitbucket.org",
        "www.bitbucket.org",
        "codeberg.org",
        "www.codeberg.org",
        "kaggle.com",
        "www.kaggle.com",
        "colab.research.google.com",
        "paperswithcode.com",
        "www.paperswithcode.com",
        "sourceforge.net",
        "www.sourceforge.net",
        "zenodo.org",
        "www.zenodo.org",
        "gitee.com",
        "www.gitee.com",
        "modelscope.cn",
        "www.modelscope.cn",
    }
)
IGNORED_PROJECT_HOSTS = frozenset(
    {
        "arxiv.org",
        "www.arxiv.org",
        "export.arxiv.org",
        "ar5iv.labs.arxiv.org",
        "ar5iv.org",
        "doi.org",
        "dx.doi.org",
        "orcid.org",
        "creativecommons.org",
        "www.creativecommons.org",
        "w3.org",
        "www.w3.org",
        "purl.org",
    }
)

# Comment metadata regexes (pages, figures, tables, venues).
PAGE_COUNT_RE = re.compile(r"\b(\d{1,4})\s*(?:pages?|pp\.?)\b", re.IGNORECASE)
FIGURE_COUNT_RE = re.compile(r"\b(\d{1,4})\s*(?:figures?|figs?\.?)\b", re.IGNORECASE)
TABLE_COUNT_RE = re.compile(r"\b(\d{1,4})\s*(?:tables?|tabs?\.?)\b", re.IGNORECASE)

KNOWN_VENUE_RE = re.compile(
    r"(?<![A-Za-z0-9])("
    r"(?:NeurIPS|NIPS|ICLR|ICML|CVPR|ICCV|ECCV|WACV|ACL|EMNLP|NAACL|EACL|COLING|COLM|"
    r"AAAI|IJCAI|KDD|SIGIR|SIGMOD|VLDB|WWW|WSDM|CIKM|RecSys|ICSE|FSE|ASE|ISSTA|PLDI|POPL|"
    r"OOPSLA|OSDI|SOSP|NSDI|ATC|EuroSys|ASPLOS|ISCA|MICRO|HPCA|MLSys|"
    r"USENIX\s+Security|IEEE\s+S&P|CCS|NDSS|CRYPTO|EUROCRYPT|ASIACRYPT|TCC|PQCrypto|"
    r"STOC|FOCS|SODA|ICALP|LICS|AISTATS|UAI|COLT|ALT|CoRL|ICRA|IROS|RSS|SIGGRAPH|"
    r"MICCAI|MIDL|INTERSPEECH|ICASSP|CHI|UIST|CSCW|JMLR|TMLR|TPAMI|Nature|Science|PNAS|"
    r"Physical\s+Review\s+Letters|Phys\.\s*Rev\.\s*Lett\.|PRL)"
    r"(?:\s*(?:20\d{2}|'\d{2}))?"
    r")(?![A-Za-z0-9])",
    re.IGNORECASE,
)
ACCEPTED_CLAUSE_RE = re.compile(
    r"\b(?:accepted(?:\s+(?:at|to|by|for|in))?|published(?:\s+(?:at|in))?|"
    r"to\s+appear(?:\s+(?:at|in))?|appears\s+in|in\s+proceedings\s+of)\s+"
    r"([A-Za-z0-9&\-./:' ]{3,80})",
    re.IGNORECASE,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def normalize_whitespace(text: str | None) -> str:
    if not text:
        return ""
    return " ".join(text.split())


def parse_iso_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def split_arxiv_id_version(raw_id: str) -> tuple[str, int | None]:
    """Split a normalized arXiv ID into (base_id, version_or_none)."""
    cleaned = raw_id.strip()
    m_new = NEW_ARXIV_ID_RE.match(cleaned)
    if m_new:
        return m_new.group(1), int(m_new.group(2)) if m_new.group(2) else None
    m_old = OLD_ARXIV_ID_RE.match(cleaned)
    if m_old:
        return m_old.group(1), int(m_old.group(2)) if m_old.group(2) else None
    return cleaned, None


def parse_arxiv_id(value: Any) -> str | None:
    """Normalize an arXiv paper ID or URL into a canonical ID (preserving version if present)."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text:
        return None

    text = text.strip("<>\"' ")
    if text.lower().startswith("arxiv:"):
        text = text[6:].strip()

    if "arxiv.org/" in text.lower() or text.lower().startswith(("http://", "https://")):
        candidate = text if "://" in text else f"https://{text}"
        parsed = urllib.parse.urlparse(candidate)
        m_path = ARXIV_URL_PATH_RE.search(parsed.path or "")
        if not m_path:
            return None
        text = m_path.group(1).strip()

    text = text.split("?", 1)[0].split("#", 1)[0].strip().rstrip("/")
    if text.lower().endswith(".pdf"):
        text = text[:-4]

    m_new = NEW_ARXIV_ID_RE.match(text)
    if m_new:
        base = m_new.group(1)
        ver = m_new.group(2)
        return f"{base}v{ver}" if ver else base

    m_old = OLD_ARXIV_ID_RE.match(text)
    if m_old:
        base = m_old.group(1)
        ver = m_old.group(2)
        return f"{base}v{ver}" if ver else base

    return None


def is_valid_category(value: str) -> bool:
    """Return True if value (with optional leading 'cat:') is valid arXiv category syntax."""
    text = value.strip()
    if text.lower().startswith("cat:"):
        text = text[4:].strip()
    return bool(text and CATEGORY_RE.match(text))


def normalize_categories(raw_categories: Any) -> list[str]:
    """Normalize and deduplicate arXiv category strings."""
    if not raw_categories:
        return []
    if isinstance(raw_categories, str):
        items = [part.strip() for part in re.split(r"[,\s]+", raw_categories) if part.strip()]
    elif isinstance(raw_categories, (list, tuple, set)):
        items = [str(item).strip() for item in raw_categories if str(item).strip()]
    else:
        return []

    seen: set[str] = set()
    cleaned: list[str] = []
    for item in items:
        cat = item[4:].strip() if item.lower().startswith("cat:") else item
        if not cat or not CATEGORY_RE.match(cat):
            continue
        key = cat.lower()
        if key not in seen:
            seen.add(key)
            cleaned.append(cat)
    return cleaned


def _format_plain_query(query: str, search_field: str) -> str:
    """Convert natural-language keywords/phrases into clean arXiv Atom search_query syntax."""
    tokens = QUERY_TOKEN_RE.findall(query.strip())
    if not tokens:
        return ""

    parts: list[str] = []
    pending_op: str | None = None
    for tok in tokens:
        upper = tok.upper()
        if upper in ("AND", "OR", "ANDNOT"):
            if parts:
                pending_op = upper
            continue

        if tok.startswith('"') and tok.endswith('"') and len(tok) > 2:
            phrase = tok[1:-1].strip()
            if not phrase:
                continue
            clause = f'{search_field}:"{phrase}"'
        else:
            term = tok.strip('()"\' ,;')
            if not term:
                continue
            clause = f"{search_field}:{term}"

        if parts:
            parts.append(pending_op or "AND")
            pending_op = None
        parts.append(clause)

    return " ".join(parts)


def build_search_query(
    *,
    query: str = "",
    search_field: str = "all",
    categories: list[str] | None = None,
    author: str = "",
) -> str:
    """Build a valid arXiv Atom `search_query` expression combining query, categories & author."""
    field = search_field if search_field in VALID_SEARCH_FIELDS else "all"
    clauses: list[str] = []

    q = query.strip()
    if q:
        if EXPLICIT_ARXIV_FIELD_RE.search(q):
            clauses.append(f"({q})")
        else:
            formatted = _format_plain_query(q, field)
            if formatted:
                clauses.append(f"({formatted})" if " " in formatted else formatted)

    cats = normalize_categories(categories)
    if cats:
        if len(cats) == 1:
            clauses.append(f"cat:{cats[0]}")
        else:
            cat_expr = " OR ".join(f"cat:{c}" for c in cats)
            clauses.append(f"({cat_expr})")

    auth = author.strip().strip('"')
    if auth:
        if " " in auth:
            clauses.append(f'au:"{auth}"')
        else:
            clauses.append(f"au:{auth}")

    return " AND ".join(clauses)


def _clean_extracted_url(raw_url: str) -> str:
    """Trim trailing punctuation from an extracted URL while keeping balanced parentheses."""
    url = raw_url.strip()
    while url and url[-1] in ".,;:!?'\"<>]}":
        url = url[:-1]
    while url.endswith(")") and url.count(")") > url.count("("):
        url = url[:-1]
    while url and url[-1] in ".,;:!?'\"":
        url = url[:-1]
    return url


def _normalize_url(url: str) -> str:
    parsed = urllib.parse.urlparse(url)
    scheme = (parsed.scheme or "https").lower()
    host = (parsed.netloc or "").lower()
    path = parsed.path or ""
    query = parsed.query or ""

    if host in ("hf.co", "www.hf.co"):
        host = "huggingface.co"
        scheme = "https"
    elif host in GITHUB_HOSTS:
        host = "github.com"
        scheme = "https"
    elif host in HUGGINGFACE_HOSTS:
        host = "huggingface.co"
        scheme = "https"
    elif host in OTHER_CODE_HOSTS:
        scheme = "https"

    if len(path) > 1:
        path = path.rstrip("/")
    if host in ("github.com", "gitlab.com", "bitbucket.org", "codeberg.org") and path.endswith(".git"):
        path = path[:-4]

    rebuilt = f"{scheme}://{host}{path}"
    if query:
        rebuilt += f"?{query}"
    return rebuilt


def extract_paper_links(
    summary: str | None,
    comment: str | None,
) -> dict[str, list[str]]:
    """Extract and classify GitHub, HuggingFace, other code & project URLs from abstract/comment."""
    combined = "\n".join(part for part in (comment or "", summary or "") if part)
    if not combined:
        return {
            "githubUrls": [],
            "huggingfaceUrls": [],
            "otherCodeUrls": [],
            "codeUrls": [],
            "projectUrls": [],
        }

    candidates: list[str] = []
    for m in HTTP_URL_RE.finditer(combined):
        cleaned = _clean_extracted_url(m.group(0))
        if cleaned:
            candidates.append(cleaned)

    for m in BARE_CODE_URL_RE.finditer(combined):
        cleaned = _clean_extracted_url("https://" + m.group(1))
        if cleaned:
            candidates.append(cleaned)

    github_urls: list[str] = []
    hf_urls: list[str] = []
    other_code_urls: list[str] = []
    project_urls: list[str] = []
    seen_norm: set[str] = set()

    for raw in candidates:
        norm = _normalize_url(raw)
        parsed = urllib.parse.urlparse(norm)
        host = (parsed.netloc or "").lower()
        path = (parsed.path or "").strip("/")
        if not host or "." not in host:
            continue

        dedupe_key = norm.lower().rstrip("/")
        if dedupe_key in seen_norm:
            continue
        seen_norm.add(dedupe_key)

        if host in GITHUB_HOSTS:
            if not path:
                continue
            github_urls.append(norm)
        elif host in HUGGINGFACE_HOSTS or host.endswith(".hf.space"):
            if host in HUGGINGFACE_HOSTS and not path:
                continue
            hf_urls.append(norm)
        elif host in OTHER_CODE_HOSTS:
            if not path:
                continue
            other_code_urls.append(norm)
        elif host in IGNORED_PROJECT_HOSTS:
            continue
        else:
            project_urls.append(norm)

    code_urls = github_urls + hf_urls + other_code_urls
    return {
        "githubUrls": github_urls,
        "huggingfaceUrls": hf_urls,
        "otherCodeUrls": other_code_urls,
        "codeUrls": code_urls,
        "projectUrls": project_urls,
    }


def extract_doi_from_text(*texts: str | None) -> str | None:
    """Fallback DOI extractor from comment/summary text if <arxiv:doi> is absent."""
    for text in texts:
        if not text:
            continue
        m = DOI_RE.search(text)
        if m:
            doi = m.group(1).rstrip(".,;:!?)]}")
            if "/" in doi:
                return doi
    return None


def extract_comment_metadata(
    comment: str | None,
    journal_ref: str | None = None,
) -> dict[str, Any]:
    """Parse pageCount, figureCount, tableCount, and venueHint from comment & journalRef."""
    page_count: int | None = None
    figure_count: int | None = None
    table_count: int | None = None
    venue_hint: str | None = None

    c = normalize_whitespace(comment)
    j = normalize_whitespace(journal_ref)

    if c:
        m_page = PAGE_COUNT_RE.search(c)
        if m_page:
            val = int(m_page.group(1))
            if 1 <= val <= 5000:
                page_count = val

        m_fig = FIGURE_COUNT_RE.search(c)
        if m_fig:
            val = int(m_fig.group(1))
            if 0 <= val <= 2000:
                figure_count = val

        m_tab = TABLE_COUNT_RE.search(c)
        if m_tab:
            val = int(m_tab.group(1))
            if 0 <= val <= 2000:
                table_count = val

        m_venue = KNOWN_VENUE_RE.search(c)
        if m_venue:
            venue_hint = normalize_whitespace(m_venue.group(1))
        else:
            m_acc = ACCEPTED_CLAUSE_RE.search(c)
            if m_acc:
                snippet = re.split(r"[.;(\[]|https?://", m_acc.group(1), maxsplit=1)[0]
                snippet = normalize_whitespace(snippet).strip(" ,:-")
                if 2 <= len(snippet) <= 80:
                    venue_hint = snippet

    if not venue_hint and j:
        m_jvenue = KNOWN_VENUE_RE.search(j)
        if m_jvenue:
            venue_hint = normalize_whitespace(m_jvenue.group(1))
        else:
            venue_hint = j[:100]

    return {
        "pageCount": page_count,
        "figureCount": figure_count,
        "tableCount": table_count,
        "venueHint": venue_hint,
    }


def parse_arxiv_atom_feed(
    xml_text: str,
    *,
    mode: str,
    scraped_at: str,
) -> dict[str, Any]:
    """Parse an arXiv Atom XML feed into structured, enriched paper records."""
    root = ET.fromstring(xml_text)

    def _int_text(path: str, default: int = 0) -> int:
        raw = root.findtext(path, default="", namespaces=XML_NS)
        try:
            return int(raw.strip())
        except (TypeError, ValueError):
            return default

    total_results = _int_text("os:totalResults", 0)
    start_index = _int_text("os:startIndex", 0)
    items_per_page = _int_text("os:itemsPerPage", 0)

    papers: list[dict[str, Any]] = []
    errors: list[str] = []

    for entry in root.findall("atom:entry", XML_NS):
        entry_id = normalize_whitespace(entry.findtext("atom:id", "", XML_NS))
        title = normalize_whitespace(entry.findtext("atom:title", "", XML_NS))
        summary = normalize_whitespace(entry.findtext("atom:summary", "", XML_NS))

        if "arxiv.org/api/errors" in entry_id.lower() or (
            title.lower() == "error" and not parse_arxiv_id(entry_id)
        ):
            errors.append(summary or entry_id or "arXiv API error entry")
            continue

        arxiv_id = parse_arxiv_id(entry_id)
        if not arxiv_id:
            continue
        base_id, version = split_arxiv_id_version(arxiv_id)

        authors: list[str] = []
        affiliations: list[str] = []
        seen_aff: set[str] = set()
        for author_el in entry.findall("atom:author", XML_NS):
            name = normalize_whitespace(author_el.findtext("atom:name", "", XML_NS))
            if name:
                authors.append(name)
            for aff_el in author_el.findall("arxiv:affiliation", XML_NS):
                aff = normalize_whitespace(aff_el.text)
                if aff and aff.lower() not in seen_aff:
                    seen_aff.add(aff.lower())
                    affiliations.append(aff)

        primary_el = entry.find("arxiv:primary_category", XML_NS)
        primary_category = (
            primary_el.attrib.get("term", "").strip() if primary_el is not None else ""
        ) or None

        categories: list[str] = []
        seen_cats: set[str] = set()
        for cat_el in entry.findall("atom:category", XML_NS):
            term = (cat_el.attrib.get("term") or "").strip()
            if term and term not in seen_cats:
                seen_cats.add(term)
                categories.append(term)
        if primary_category and primary_category not in seen_cats:
            categories.insert(0, primary_category)
        if not primary_category and categories:
            primary_category = categories[0]

        published_at = normalize_whitespace(entry.findtext("atom:published", "", XML_NS)) or None
        updated_at = normalize_whitespace(entry.findtext("atom:updated", "", XML_NS)) or None

        comment = normalize_whitespace(entry.findtext("arxiv:comment", "", XML_NS)) or None
        journal_ref = normalize_whitespace(entry.findtext("arxiv:journal_ref", "", XML_NS)) or None
        doi = normalize_whitespace(entry.findtext("arxiv:doi", "", XML_NS)) or None

        if not doi:
            for link_el in entry.findall("atom:link", XML_NS):
                if (link_el.attrib.get("title") or "").lower() == "doi":
                    href = (link_el.attrib.get("href") or "").strip()
                    doi = extract_doi_from_text(href)
                    if doi:
                        break
        if not doi:
            doi = extract_doi_from_text(comment, journal_ref)

        links = extract_paper_links(summary, comment)
        comment_meta = extract_comment_metadata(comment, journal_ref)

        abstract_url = f"https://arxiv.org/abs/{arxiv_id}"
        pdf_url = f"https://arxiv.org/pdf/{arxiv_id}"
        html_url = f"https://arxiv.org/html/{arxiv_id}"

        papers.append(
            {
                "recordType": "paper",
                "mode": mode,
                "rank": 0,
                "arxivId": arxiv_id,
                "baseId": base_id,
                "version": version,
                "title": title,
                "summary": summary,
                "authors": authors,
                "authorCount": len(authors),
                "affiliations": affiliations,
                "primaryCategory": primary_category,
                "categories": categories,
                "publishedAt": published_at,
                "updatedAt": updated_at,
                "abstractUrl": abstract_url,
                "pdfUrl": pdf_url,
                "htmlUrl": html_url,
                "comment": comment,
                "journalRef": journal_ref,
                "doi": doi,
                "doiUrl": f"https://doi.org/{doi}" if doi else None,
                "pageCount": comment_meta["pageCount"],
                "figureCount": comment_meta["figureCount"],
                "tableCount": comment_meta["tableCount"],
                "venueHint": comment_meta["venueHint"],
                "hasCode": bool(links["codeUrls"]),
                "hasProjectPage": bool(links["projectUrls"]),
                "githubUrls": links["githubUrls"],
                "huggingfaceUrls": links["huggingfaceUrls"],
                "otherCodeUrls": links["otherCodeUrls"],
                "codeUrls": links["codeUrls"],
                "projectUrls": links["projectUrls"],
                "citationCount": None,
                "crossrefPublisher": None,
                "crossrefContainerTitle": None,
                "crossrefType": None,
                "scrapedAt": scraped_at,
            }
        )

    return {
        "totalResults": total_results,
        "startIndex": start_index,
        "itemsPerPage": items_per_page,
        "papers": papers,
        "errors": errors,
    }


def _decode_http_body(raw_bytes: bytes, content_encoding: str) -> str:
    encoding = content_encoding.lower()
    if "gzip" in encoding:
        raw_bytes = gzip.decompress(raw_bytes)
    elif "deflate" in encoding:
        try:
            raw_bytes = zlib.decompress(raw_bytes)
        except zlib.error:
            raw_bytes = zlib.decompress(raw_bytes, -zlib.MAX_WBITS)
    return raw_bytes.decode("utf-8", errors="replace")


def default_http_get(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    timeout_s: float = DEFAULT_HTTP_TIMEOUT_S,
) -> HttpGetResult:
    """Pure-stdlib HTTP GET returning (status_code, body_text, lowercased_headers)."""
    full_url = url
    if params:
        encoded = urllib.parse.urlencode(params)
        sep = "&" if "?" in url else "?"
        full_url = f"{url}{sep}{encoded}"

    req_headers = {"Accept-Encoding": "gzip, deflate"}
    if headers:
        req_headers.update(headers)

    req = urllib.request.Request(full_url, headers=req_headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = int(getattr(resp, "status", 200))
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            body = _decode_http_body(resp.read(), resp_headers.get("content-encoding", ""))
            return status, body, resp_headers
    except urllib.error.HTTPError as exc:
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        try:
            raw_err = exc.read()
        except Exception:
            raw_err = b""
        body = _decode_http_body(raw_err, resp_headers.get("content-encoding", "")) if raw_err else ""
        return int(exc.code), body, resp_headers
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise TimeoutError(f"Request timed out for {full_url}") from exc
        raise


def _check_deadline(deadline: float | None, default_timeout_s: float = DEFAULT_HTTP_TIMEOUT_S) -> float:
    if deadline is None:
        return default_timeout_s
    remaining = deadline - time.monotonic()
    if remaining <= 0.05:
        raise TimeoutError("arXiv/Crossref API call timed out.")
    return min(default_timeout_s, remaining)


def _sleep_respecting_deadline(
    seconds: float,
    deadline: float | None,
    sleep_fn: SleepFn,
) -> None:
    if seconds <= 0:
        return
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0.05:
            raise TimeoutError("arXiv/Crossref API call timed out.")
        if seconds >= remaining:
            raise TimeoutError("arXiv/Crossref API call would exceed timeout during retry/pacing wait.")
    sleep_fn(seconds)


def _fetch_arxiv_feed(
    http_get: HttpGetter,
    params: dict[str, Any],
    *,
    max_retries: int = 3,
    retry_base_delay: float = 2.0,
    deadline: float | None = None,
    sleep_fn: SleepFn = time.sleep,
) -> str:
    """Fetch an arXiv Atom XML page with retry & exponential backoff on transient failures."""
    headers = {
        "User-Agent": ARXIV_USER_AGENT,
        "Accept": "application/atom+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            timeout = _check_deadline(deadline)
            status, text, resp_headers = http_get(ARXIV_API_URL, params, headers, timeout)
            if status in RETRYABLE_STATUSES:
                if attempt < max_retries - 1:
                    retry_after = resp_headers.get("retry-after", "").strip()
                    if retry_after.isdigit():
                        delay = min(float(retry_after), 10.0)
                    else:
                        delay = min(retry_base_delay * (attempt + 1), 10.0)
                    _sleep_respecting_deadline(delay, deadline, sleep_fn)
                    continue
                raise RuntimeError(f"arXiv API returned HTTP {status}")
            if status != 200:
                raise RuntimeError(f"arXiv API returned HTTP {status}")
            if "<feed" not in text:
                raise ValueError("Unexpected non-Atom response from arXiv API")
            return text
        except TimeoutError:
            raise
        except (urllib.error.URLError, OSError, RuntimeError, ValueError) as exc:
            last_exc = exc
            if attempt < max_retries - 1:
                delay = min(retry_base_delay * (attempt + 1), 8.0)
                _sleep_respecting_deadline(delay, deadline, sleep_fn)
                continue
            raise
    assert last_exc is not None
    raise last_exc


def _fetch_crossref_work(
    http_get: HttpGetter,
    doi: str,
    *,
    deadline: float | None = None,
    sleep_fn: SleepFn = time.sleep,
) -> dict[str, Any] | None:
    """Lookup citation count & publisher metadata for a single DOI via Crossref."""
    url = f"{CROSSREF_API_BASE}/{urllib.parse.quote(doi, safe='/')}"
    headers = {
        "User-Agent": CROSSREF_USER_AGENT,
        "Accept": "application/json",
    }
    for attempt in range(2):
        try:
            timeout = _check_deadline(deadline, default_timeout_s=10.0)
            status, body, _ = http_get(url, None, headers, timeout)
            if status == 404:
                return None
            if status in RETRYABLE_STATUSES and attempt == 0:
                _sleep_respecting_deadline(1.0, deadline, sleep_fn)
                continue
            if status != 200:
                return None
            payload = json.loads(body)
            message = payload.get("message") if isinstance(payload, dict) else None
            if not isinstance(message, dict):
                return None
            raw_cites = message.get("is-referenced-by-count")
            citation_count = int(raw_cites) if isinstance(raw_cites, (int, float)) else None
            containers = message.get("container-title") or []
            container_title = (
                normalize_whitespace(containers[0])
                if isinstance(containers, list) and containers
                else None
            )
            publisher = normalize_whitespace(message.get("publisher")) or None
            work_type = normalize_whitespace(message.get("type")) or None
            return {
                "citationCount": citation_count,
                "crossrefPublisher": publisher,
                "crossrefContainerTitle": container_title,
                "crossrefType": work_type,
            }
        except TimeoutError:
            return None
        except (urllib.error.URLError, OSError, ValueError, TypeError):
            if attempt == 0:
                try:
                    _sleep_respecting_deadline(0.5, deadline, sleep_fn)
                except TimeoutError:
                    return None
                continue
            return None
    return None


def enrich_crossref_citations(
    records: list[dict[str, Any]],
    *,
    http_get: HttpGetter = default_http_get,
    concurrency: int = 5,
    deadline: float | None = None,
    sleep_fn: SleepFn = time.sleep,
) -> dict[str, int]:
    """Concurrently enrich records that have a DOI with Crossref citation counts."""
    unique_dois: list[str] = []
    seen: set[str] = set()
    for rec in records:
        doi = rec.get("doi")
        if doi and doi.lower() not in seen:
            seen.add(doi.lower())
            unique_dois.append(doi)

    if not unique_dois:
        return {"doiCandidates": 0, "crossrefEnriched": 0}

    workers = max(MIN_CONCURRENCY, min(int(concurrency), MAX_CONCURRENCY, len(unique_dois)))
    by_doi: dict[str, dict[str, Any]] = {}

    if workers == 1 or len(unique_dois) == 1:
        for doi in unique_dois:
            data = _fetch_crossref_work(http_get, doi, deadline=deadline, sleep_fn=sleep_fn)
            if data is not None:
                by_doi[doi.lower()] = data
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [
                (doi, pool.submit(_fetch_crossref_work, http_get, doi, deadline=deadline, sleep_fn=sleep_fn))
                for doi in unique_dois
            ]
            for doi, fut in futures:
                data = fut.result()
                if data is not None:
                    by_doi[doi.lower()] = data

    enriched = 0
    for rec in records:
        doi = rec.get("doi")
        if not doi:
            continue
        meta = by_doi.get(doi.lower())
        if meta:
            rec["citationCount"] = meta["citationCount"]
            rec["crossrefPublisher"] = meta["crossrefPublisher"]
            rec["crossrefContainerTitle"] = meta["crossrefContainerTitle"]
            rec["crossrefType"] = meta["crossrefType"]
            enriched += 1

    return {"doiCandidates": len(unique_dois), "crossrefEnriched": enriched}


def scrape_arxiv(
    *,
    mode: str = "search",
    query: str = "",
    search_field: str = "all",
    categories: list[str] | str | None = None,
    author: str = "",
    paper_ids: list[str] | str | None = None,
    sort_by: str = "submittedDate",
    sort_order: str = "descending",
    with_code_only: bool = False,
    days_back: int = 0,
    include_crossref_citations: bool = False,
    max_items: int = 30,
    concurrency: int = 5,
    page_delay_secs: float = DEFAULT_PAGE_DELAY_SECS,
    timeout_s: float = 25.0,
    http_get: HttpGetter = default_http_get,
    sleep_fn: SleepFn = time.sleep,
) -> dict[str, Any]:
    """Execute one of the 3 arXiv extraction modes and return records + run telemetry."""
    started = time.monotonic()
    deadline = started + max(1.0, float(timeout_s)) if timeout_s and timeout_s > 0 else None
    scraped_at = utc_now_iso()

    norm_mode = (mode or "search").strip().lower()
    if norm_mode not in VALID_MODES:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of {VALID_MODES}")

    norm_field = (search_field or "all").strip().lower()
    if norm_field not in VALID_SEARCH_FIELDS:
        norm_field = "all"

    norm_sort_by = (sort_by or "submittedDate").strip()
    if norm_sort_by not in VALID_SORT_BY:
        norm_sort_by = "submittedDate"

    norm_sort_order = (sort_order or "descending").strip().lower()
    if norm_sort_order not in VALID_SORT_ORDER:
        norm_sort_order = "descending"

    limit = max(MIN_MAX_ITEMS, min(int(max_items), MAX_MAX_ITEMS))
    conc = max(MIN_CONCURRENCY, min(int(concurrency), MAX_CONCURRENCY))
    days = max(0, int(days_back or 0))
    cutoff_dt = (datetime.now(timezone.utc) - timedelta(days=days)) if days > 0 else None

    norm_cats = normalize_categories(categories)
    records: list[dict[str, Any]] = []
    seen_base_ids: set[str] = set()
    meta: dict[str, Any] = {
        "mode": norm_mode,
        "requestsMade": 0,
        "totalAvailable": None,
        "scannedEntries": 0,
        "withCodeCount": 0,
        "errors": [],
    }

    if norm_mode == "paper_ids":
        raw_list = [paper_ids] if isinstance(paper_ids, str) else list(paper_ids or [])
        normalized_ids: list[str] = []
        seen_req_ids: set[str] = set()
        invalid_inputs: list[str] = []

        for raw_item in raw_list:
            parsed_id = parse_arxiv_id(raw_item)
            if not parsed_id:
                if str(raw_item).strip():
                    invalid_inputs.append(str(raw_item).strip())
                continue
            if parsed_id.lower() not in seen_req_ids:
                seen_req_ids.add(parsed_id.lower())
                normalized_ids.append(parsed_id)

        if not normalized_ids:
            raise ValueError(
                "Mode 'paper_ids' requires at least one valid arXiv paper ID or URL "
                "(e.g. '2401.00001', '1706.03762', or 'https://arxiv.org/abs/1706.03762')."
            )

        if invalid_inputs:
            meta["invalidPaperIds"] = invalid_inputs

        target_ids = normalized_ids[:limit]
        meta["requestedIds"] = len(target_ids)

        fetched_by_key: dict[str, dict[str, Any]] = {}
        for batch_idx, start in enumerate(range(0, len(target_ids), ARXIV_ID_BATCH_SIZE)):
            if batch_idx > 0 and page_delay_secs > 0:
                _sleep_respecting_deadline(page_delay_secs, deadline, sleep_fn)
            batch = target_ids[start : start + ARXIV_ID_BATCH_SIZE]
            xml_text = _fetch_arxiv_feed(
                http_get,
                {
                    "id_list": ",".join(batch),
                    "start": 0,
                    "max_results": len(batch),
                },
                retry_base_delay=2.0 if page_delay_secs > 0 else 0.0,
                deadline=deadline,
                sleep_fn=sleep_fn,
            )
            meta["requestsMade"] += 1
            parsed = parse_arxiv_atom_feed(xml_text, mode=norm_mode, scraped_at=scraped_at)
            meta["errors"].extend(parsed["errors"])
            meta["scannedEntries"] += len(parsed["papers"])
            for paper in parsed["papers"]:
                fetched_by_key[paper["arxivId"].lower()] = paper
                fetched_by_key[paper["baseId"].lower()] = paper

        for req_id in target_ids:
            req_base, _ = split_arxiv_id_version(req_id)
            paper = fetched_by_key.get(req_id.lower()) or fetched_by_key.get(req_base.lower())
            if paper and paper["baseId"].lower() not in seen_base_ids:
                seen_base_ids.add(paper["baseId"].lower())
                records.append(paper)
                if len(records) >= limit:
                    break
        meta["totalAvailable"] = len(records)
    else:
        effective_query = query.strip() if norm_mode == "search" else ""
        effective_author = author.strip() if norm_mode == "search" else ""
        effective_cats = list(norm_cats)

        if norm_mode == "category_latest" and not effective_cats:
            effective_cats = ["cs.AI"]
        elif norm_mode == "search" and not effective_query and not effective_cats and not effective_author:
            effective_cats = ["cs.AI"]

        search_expr = build_search_query(
            query=effective_query,
            search_field=norm_field,
            categories=effective_cats,
            author=effective_author,
        )
        if not search_expr:
            raise ValueError("Unable to construct a valid arXiv search query from inputs.")

        meta["searchQuery"] = search_expr
        meta["categories"] = effective_cats
        meta["sortBy"] = norm_sort_by
        meta["sortOrder"] = norm_sort_order
        meta["withCodeOnly"] = bool(with_code_only)

        start_offset = 0
        max_pages = (
            max(5, min(15, (limit // 15) + 4))
            if (with_code_only or days > 0)
            else max(1, (limit + ARXIV_MAX_PAGE_SIZE - 1) // ARXIV_MAX_PAGE_SIZE + 1)
        )

        for page_idx in range(max_pages):
            remaining = limit - len(records)
            if remaining <= 0:
                break
            if page_idx > 0 and page_delay_secs > 0:
                _sleep_respecting_deadline(page_delay_secs, deadline, sleep_fn)

            if with_code_only or days > 0:
                page_size = min(ARXIV_MAX_PAGE_SIZE, max(40, remaining * 4))
            else:
                page_size = min(ARXIV_MAX_PAGE_SIZE, remaining)

            xml_text = _fetch_arxiv_feed(
                http_get,
                {
                    "search_query": search_expr,
                    "start": start_offset,
                    "max_results": page_size,
                    "sortBy": norm_sort_by,
                    "sortOrder": norm_sort_order,
                },
                retry_base_delay=2.0 if page_delay_secs > 0 else 0.0,
                deadline=deadline,
                sleep_fn=sleep_fn,
            )
            meta["requestsMade"] += 1
            parsed = parse_arxiv_atom_feed(xml_text, mode=norm_mode, scraped_at=scraped_at)
            meta["errors"].extend(parsed["errors"])
            if meta["totalAvailable"] is None:
                meta["totalAvailable"] = parsed["totalResults"]

            entries = parsed["papers"]
            meta["scannedEntries"] += len(entries)
            if not entries:
                break

            hit_cutoff = False
            for paper in entries:
                if cutoff_dt is not None:
                    pub_dt = parse_iso_datetime(paper.get("publishedAt"))
                    if pub_dt is not None and pub_dt < cutoff_dt:
                        if norm_sort_by == "submittedDate" and norm_sort_order == "descending":
                            hit_cutoff = True
                            break
                        continue

                if with_code_only and not paper.get("hasCode"):
                    continue

                bkey = paper["baseId"].lower()
                if bkey in seen_base_ids:
                    continue
                seen_base_ids.add(bkey)
                records.append(paper)
                if len(records) >= limit:
                    break

            start_offset += len(entries)
            total_avail = meta["totalAvailable"] or 0
            if hit_cutoff or len(entries) < page_size or (total_avail > 0 and start_offset >= total_avail):
                break

    if include_crossref_citations and records:
        cr_stats = enrich_crossref_citations(
            records,
            http_get=http_get,
            concurrency=conc,
            deadline=deadline,
            sleep_fn=sleep_fn,
        )
        meta.update(cr_stats)

    for idx, rec in enumerate(records, start=1):
        rec["rank"] = idx

    meta["withCodeCount"] = sum(1 for r in records if r.get("hasCode"))
    elapsed = round(time.monotonic() - started, 3)

    return {
        "mode": norm_mode,
        "records": records,
        "meta": meta,
        "elapsed_sec": elapsed,
    }
