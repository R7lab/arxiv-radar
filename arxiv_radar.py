#!/usr/bin/env python3
"""arXiv-Radar — Zero-Key arXiv Paper Search, Code Links & Crossref Citations.

Zero external dependencies (Python 3.12+ stdlib only).

Provides:
  1. Pure-stdlib CLI across 3 modes (`search`, `category_latest`, `paper_ids`):
       arxiv-radar --mode search --query "world model" --with-code-only --limit 10
       arxiv-radar --mode category_latest --categories cs.AI,cs.CR --limit 10
       arxiv-radar --mode paper_ids --paper-ids 1512.03385,1706.03762 --json
  2. Local MCP 2025-03-26 NDJSON stdio server (`arxiv-radar --stdio` / `arxiv-radar-mcp`)
     exposing the exact same 3 Glama Grade-A tools as `https://r7ai.xyz/arxiv/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `search_arxiv_papers`
       - `get_arxiv_category_latest`
       - `lookup_arxiv_paper_citations`
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
import threading
import time
from typing import Any

import arxiv_client

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "arxiv-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20
DEFAULT_TOOL_TIMEOUT_S = 25.0
DEFAULT_MIN_INTERVAL_S = 3.1
DEFAULT_CACHE_TTL_S = 60.0
DEFAULT_CACHE_MAX = 64

PUBLIC_BASE_URL = "https://r7ai.xyz/arxiv"
GITHUB_REPO_URL = "https://github.com/R7lab/arxiv-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/arxiv/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/arxiv-papers"
APIFY_ACTOR_URL = "https://apify.com/r7lab/arxiv-research-papers-scraper"

CAP_ARXIV_MAX_ITEMS = 20
CLI_ARXIV_MAX_ITEMS = 1000

VALID_SORT_BY = frozenset(arxiv_client.VALID_SORT_BY)

_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_free_calls_this_hour": {"type": "integer"},
        "bulk_unlimited_apify": {"type": "string"},
        "bulk_actor_apify": {"type": "string"},
        "x402_rest_api": {"type": "string"},
        "open_source_mcp": {"type": "string"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}


def _envelope_output_schema(data_schema: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "tool": {"type": "string"},
            "data": data_schema,
            "_meta": _MCP_META_OUTPUT_SCHEMA,
        },
        "required": ["tool", "data", "_meta"],
    }


MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "search_arxiv_papers",
        "description": (
            "Search the official arXiv Atom API (export.arxiv.org) by keywords, quoted phrases, author, "
            "or categories with automatic extraction of GitHub, HuggingFace, GitLab/Colab/Kaggle & project "
            "website URLs, direct PDF & HTML5 URLs, comment metadata (`pageCount`, `figureCount`, "
            "`tableCount`, `venueHint` such as NeurIPS/ICLR/ICML), and optional Crossref DOI citation counts. "
            "Use this tool for topic, keyword, author, or code-repo paper discovery across arXiv (use "
            "get_arxiv_category_latest to stream the newest daily submissions in specific arXiv categories "
            "without a keyword filter, or lookup_arxiv_paper_citations when you already have exact arXiv IDs "
            "or URLs and want metadata plus Crossref citation counts). Parameters (all optional; defaults to "
            "cs.AI if query/categories/author are all omitted): `query` (max 200 chars; natural keywords, "
            "quoted phrases, or explicit arXiv syntax like ti:/au:/cat:), `categories` (up to 8 arXiv codes "
            "such as ['cs.AI','cs.CL']), `author` (max 100 chars), `sort_by` ('submittedDate' default, "
            "'relevance', or 'lastUpdatedDate'), `with_code_only` (boolean, default false; keeps only papers "
            "with extracted GitHub/HF/code URLs), `days_back` (integer 0-3650, 0 = all time), "
            "`include_crossref_citations` (boolean, default false), and `limit` (integer 1-20, default 10). "
            "Returns JSON `{tool, data: {mode, count, records[], meta, elapsed_sec, bulk_actor_url}, _meta}`; "
            "invalid enums, invalid categories, or unknown keys return `isError: true` (`invalid_arguments`), "
            "upstream arXiv/Crossref errors return `isError: true` (`tool_execution_error`), timeouts return "
            "`isError: true` (`tool_timeout`), and zero matches return `count: 0`, `records: []`. Read-only "
            "public API query with zero state mutation, no API key required, unlimited via local Docker stdio "
            "(with polite 3.1s pacing between arXiv requests; or 15 free calls/hour per IP on remote "
            "https://r7ai.xyz/arxiv/api/mcp), ~0.4-4s typical latency (longer when "
            "`include_crossref_citations=true`), 25s max timeout. For zero-rate-limit paid runs up to 50 "
            "papers/call ($0.01 Base/Polygon USDC via x402 v2), call "
            f"POST {X402_REST_URL}; for bulk 1,000-paper sweeps, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Search arXiv Research Papers & Extract GitHub/HF Code Links",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Search keywords, quoted phrase, or explicit arXiv query syntax (e.g. 'world model', 'post-quantum cryptography').",
                    "default": "",
                    "maxLength": 200,
                },
                "categories": {
                    "type": "array",
                    "items": {"type": "string"},
                    "maxItems": 8,
                    "description": "Optional arXiv category filters (e.g. ['cs.AI', 'cs.LG', 'cs.CL', 'cs.CR']).",
                },
                "author": {
                    "type": "string",
                    "description": "Optional author name filter (e.g. 'Yann LeCun').",
                    "default": "",
                    "maxLength": 100,
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["submittedDate", "relevance", "lastUpdatedDate"],
                    "description": "Result sort order: 'submittedDate' (default), 'relevance', or 'lastUpdatedDate'.",
                    "default": "submittedDate",
                },
                "with_code_only": {
                    "type": "boolean",
                    "description": "When true, return only papers with at least one extracted GitHub, HuggingFace, or code repo URL.",
                    "default": False,
                },
                "days_back": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 3650,
                    "description": "Restrict results to papers published within the last N days (0 = no cutoff).",
                    "default": 0,
                },
                "include_crossref_citations": {
                    "type": "boolean",
                    "description": "When true, enrich DOI-bearing papers with live Crossref citationCount and publisher info (default false).",
                    "default": False,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_ARXIV_MAX_ITEMS,
                    "description": f"Maximum papers to return (integer 1..{CAP_ARXIV_MAX_ITEMS}, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "const": "search"},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "arxivId": {"type": "string"},
                                "baseId": {"type": "string"},
                                "title": {"type": "string"},
                                "summary": {"type": "string"},
                                "authors": {"type": "array", "items": {"type": "string"}},
                                "primaryCategory": {"type": ["string", "null"]},
                                "categories": {"type": "array", "items": {"type": "string"}},
                                "publishedAt": {"type": ["string", "null"]},
                                "abstractUrl": {"type": "string"},
                                "pdfUrl": {"type": "string"},
                                "htmlUrl": {"type": "string"},
                                "doi": {"type": ["string", "null"]},
                                "venueHint": {"type": ["string", "null"]},
                                "hasCode": {"type": "boolean"},
                                "githubUrls": {"type": "array", "items": {"type": "string"}},
                                "huggingfaceUrls": {"type": "array", "items": {"type": "string"}},
                                "codeUrls": {"type": "array", "items": {"type": "string"}},
                                "citationCount": {"type": ["integer", "null"]},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
    {
        "name": "get_arxiv_category_latest",
        "description": (
            "Stream the latest arXiv submissions across one or more subject categories (e.g. cs.AI, cs.LG, "
            "cs.CL, cs.CR, stat.ML, quant-ph) ordered newest-first (`submittedDate` descending), complete with "
            "automatic GitHub/HuggingFace/project link extraction, direct PDF/HTML5 URLs, and venue/page "
            "comment parsing. Use this tool to monitor daily/recent preprints in specific scientific categories "
            "(use search_arxiv_papers for keyword, phrase, or author searches, or lookup_arxiv_paper_citations "
            "when you already have exact arXiv IDs/URLs and want Crossref citation enrichment). Parameters: "
            "`categories` (optional list of up to 8 arXiv categories, defaults to ['cs.AI']), `with_code_only` "
            "(boolean, default false; keeps only papers with extracted GitHub/HF/code URLs), `days_back` "
            "(integer 0-3650, 0 = no cutoff), `include_crossref_citations` (boolean, default false), and "
            "`limit` (integer 1-20, default 10). Returns JSON `{tool, data: {mode, count, records[], meta, "
            "elapsed_sec, bulk_actor_url}, _meta}`; invalid category syntax or unknown keys return "
            "`isError: true` (`invalid_arguments`), upstream arXiv failures return `isError: true` "
            "(`tool_execution_error`), timeouts return `isError: true` (`tool_timeout`), and empty windows "
            "return `count: 0`, `records: []`. Read-only public API query with zero state mutation, no API key "
            "required, unlimited via local Docker stdio (with polite 3.1s pacing between arXiv requests; or "
            "15 free calls/hour per IP on remote https://r7ai.xyz/arxiv/api/mcp), ~0.4-4s typical latency, "
            "25s max timeout. For zero-rate-limit paid runs up to 50 papers/call ($0.01 Base/Polygon USDC via "
            f"x402 v2), call POST {X402_REST_URL}; for bulk 1,000-paper daily feeds, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Fetch Latest arXiv Preprints by Category",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "categories": {
                    "type": "array",
                    "items": {"type": "string"},
                    "maxItems": 8,
                    "description": "arXiv subject categories to monitor (e.g. ['cs.AI', 'cs.CR', 'quant-ph']; defaults to ['cs.AI']).",
                    "default": ["cs.AI"],
                },
                "with_code_only": {
                    "type": "boolean",
                    "description": "When true, return only latest submissions containing a GitHub, HuggingFace, or code URL.",
                    "default": False,
                },
                "days_back": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 3650,
                    "description": "Restrict to papers submitted within the last N days (0 = no cutoff).",
                    "default": 0,
                },
                "include_crossref_citations": {
                    "type": "boolean",
                    "description": "When true, enrich DOI-bearing papers with Crossref citationCount (default false).",
                    "default": False,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_ARXIV_MAX_ITEMS,
                    "description": f"Maximum latest papers to return (integer 1..{CAP_ARXIV_MAX_ITEMS}, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "const": "category_latest"},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "arxivId": {"type": "string"},
                                "baseId": {"type": "string"},
                                "title": {"type": "string"},
                                "authors": {"type": "array", "items": {"type": "string"}},
                                "primaryCategory": {"type": ["string", "null"]},
                                "publishedAt": {"type": ["string", "null"]},
                                "abstractUrl": {"type": "string"},
                                "pdfUrl": {"type": "string"},
                                "htmlUrl": {"type": "string"},
                                "hasCode": {"type": "boolean"},
                                "codeUrls": {"type": "array", "items": {"type": "string"}},
                                "venueHint": {"type": ["string", "null"]},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
    {
        "name": "lookup_arxiv_paper_citations",
        "description": (
            "Look up one or more exact arXiv paper IDs or arxiv.org URLs (new-style YYMM.NNNNN[vN] and "
            "legacy archive/YYMMNNN) and enrich them with extracted GitHub/HuggingFace/project URLs, "
            "PDF/HTML5 full-paper links, venue/page metadata, and live Crossref REST API DOI citation "
            "counts (`citationCount`, `crossrefPublisher`, `crossrefContainerTitle`, `crossrefType`). Use "
            "this tool once you have specific arXiv IDs or URLs to inspect details and citations (use "
            "search_arxiv_papers to find papers by keyword/author first, or get_arxiv_category_latest to "
            "browse newest preprints in a subject category). Parameters: required `paper_ids` (array of 1-20 "
            "arXiv IDs or URLs, e.g. ['1512.03385', 'https://arxiv.org/abs/1706.03762']), optional "
            "`include_crossref_citations` (boolean, default true; queries Crossref for any paper with a DOI; "
            "papers without a registered DOI return `citationCount: null`), and `limit` (integer 1-20, "
            "default 10). Returns JSON `{tool, data: {mode, count, records[], meta: {requestedIds, "
            "doiCandidates, crossrefEnriched}, elapsed_sec, bulk_actor_url}, _meta}`; missing/unparseable "
            "`paper_ids` or unexpected keys return `isError: true` (`invalid_arguments`), upstream errors "
            "return `isError: true` (`tool_execution_error`), and timeouts return `isError: true` "
            "(`tool_timeout`). Read-only public API query with zero state mutation, no API key required, "
            "unlimited via local Docker stdio (with polite 3.1s pacing between arXiv requests; or 15 free "
            "calls/hour per IP on remote https://r7ai.xyz/arxiv/api/mcp), ~0.8-5s typical latency, 25s max "
            "timeout. For zero-rate-limit paid runs up to 50 papers/call ($0.01 Base/Polygon USDC via x402 v2), "
            f"call POST {X402_REST_URL}; for bulk 1,000-paper lookups, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Lookup Exact arXiv Papers, Code Links & Crossref DOI Citations",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "paper_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 5, "maxLength": 200},
                    "minItems": 1,
                    "maxItems": 20,
                    "description": "1 to 20 arXiv paper IDs or arxiv.org URLs (e.g. ['1512.03385', '1706.03762', 'https://arxiv.org/abs/2005.14165']).",
                },
                "include_crossref_citations": {
                    "type": "boolean",
                    "description": "Enrich DOI-bearing papers via Crossref REST API for citationCount & publisher metadata (default true).",
                    "default": True,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_ARXIV_MAX_ITEMS,
                    "description": f"Maximum papers to return (integer 1..{CAP_ARXIV_MAX_ITEMS}, default 10).",
                    "default": 10,
                },
            },
            "required": ["paper_ids"],
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "const": "paper_ids"},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "arxivId": {"type": "string"},
                                "baseId": {"type": "string"},
                                "title": {"type": "string"},
                                "authors": {"type": "array", "items": {"type": "string"}},
                                "doi": {"type": ["string", "null"]},
                                "doiUrl": {"type": ["string", "null"]},
                                "citationCount": {"type": ["integer", "null"]},
                                "crossrefPublisher": {"type": ["string", "null"]},
                                "crossrefContainerTitle": {"type": ["string", "null"]},
                                "crossrefType": {"type": ["string", "null"]},
                                "abstractUrl": {"type": "string"},
                                "pdfUrl": {"type": "string"},
                                "htmlUrl": {"type": "string"},
                                "hasCode": {"type": "boolean"},
                                "codeUrls": {"type": "array", "items": {"type": "string"}},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
]

MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


# ---------------------------------------------------------------------------
# Strict Argument Validation
# ---------------------------------------------------------------------------


def _validate_allowed_keys(arguments: dict[str, Any], allowed: frozenset[str], tool_name: str) -> None:
    unknown = sorted(set(arguments.keys()) - allowed)
    if unknown:
        raise ValueError(
            f"Unknown argument(s) for `{tool_name}`: {', '.join(unknown)}. "
            f"Allowed keys: {', '.join(sorted(allowed))}."
        )


def _validate_int(
    value: Any,
    *,
    default: int,
    minimum: int,
    maximum: int,
    field: str,
) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return default
        if not re.fullmatch(r"[+-]?\d+", stripped):
            raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
        parsed = int(stripped)
    elif isinstance(value, int):
        parsed = value
    else:
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if parsed < minimum or parsed > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum} (got {parsed}).")
    return parsed


def _validate_str(
    value: Any,
    *,
    default: str = "",
    max_length: int,
    field: str,
) -> str:
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"`{field}` must be a string.")
    trimmed = value.strip()
    if len(trimmed) > max_length:
        raise ValueError(f"`{field}` exceeds maximum length of {max_length} characters.")
    return trimmed


def _validate_bool(value: Any, *, default: bool, field: str) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    raise ValueError(f"`{field}` must be a boolean (true or false).")


def _validate_categories(value: Any, *, max_items: int = 8) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("`categories` must be an array of arXiv category strings (e.g. ['cs.AI', 'cs.CL']).")
    if len(value) > max_items:
        raise ValueError(f"`categories` accepts at most {max_items} category codes (got {len(value)}).")
    raw_items: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError("Every entry in `categories` must be a non-empty string (e.g. 'cs.AI').")
        cleaned = item.strip()
        if not arxiv_client.is_valid_category(cleaned):
            raise ValueError(
                f"Invalid arXiv category {cleaned!r}. "
                "Provide valid arXiv category codes like ['cs.AI', 'cs.CL', 'cs.CR', 'quant-ph']."
            )
        raw_items.append(cleaned)
    return arxiv_client.normalize_categories(raw_items)


def _validate_paper_ids(value: Any, *, max_items: int = 20) -> list[str]:
    if not isinstance(value, list) or not value:
        raise ValueError(
            "`paper_ids` is required and must be a non-empty array of arXiv IDs or URLs "
            "(e.g. ['1512.03385', 'https://arxiv.org/abs/1706.03762'])."
        )
    if len(value) > max_items:
        raise ValueError(f"`paper_ids` accepts at most {max_items} IDs per call (got {len(value)}).")
    cleaned_items: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ValueError("Every entry in `paper_ids` must be a string arXiv ID or arxiv.org URL.")
        trimmed = item.strip()
        if len(trimmed) < 5 or len(trimmed) > 200:
            raise ValueError(
                f"Invalid `paper_ids` entry {item!r}: length must be between 5 and 200 characters."
            )
        cleaned_items.append(trimmed)
    if not any(arxiv_client.parse_arxiv_id(pid) for pid in cleaned_items):
        raise ValueError(
            f"No valid arXiv paper IDs found in `paper_ids`: {cleaned_items!r}."
        )
    return cleaned_items


# ---------------------------------------------------------------------------
# Runtime & MCP 2025-03-26 JSON-RPC Dispatcher
# ---------------------------------------------------------------------------


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


class ArXivRadarRuntime:
    """Core runtime driving both the CLI and the local MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        http_get: arxiv_client.HttpGetter = arxiv_client.default_http_get,
        sleep_fn: arxiv_client.SleepFn = time.sleep,
        timeout_s: float = DEFAULT_TOOL_TIMEOUT_S,
        page_delay_secs: float = DEFAULT_MIN_INTERVAL_S,
        min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
        cache_ttl_s: float = DEFAULT_CACHE_TTL_S,
        transport: str = "stdio",
    ) -> None:
        self.http_get = http_get
        self.sleep_fn = sleep_fn
        self.timeout_s = timeout_s
        self.page_delay_secs = page_delay_secs
        self.min_interval_s = min_interval_s
        self.cache_ttl_s = cache_ttl_s
        self.transport = transport
        self._pace_lock = threading.Lock()
        self._last_req_ts = 0.0
        self._cache_lock = threading.Lock()
        self._cache: dict[tuple[Any, ...], tuple[float, dict[str, Any]]] = {}

    def _pace_before_call(self) -> None:
        if self.min_interval_s <= 0.0:
            return
        wait_s = 0.0
        with self._pace_lock:
            now = time.monotonic()
            delta = now - self._last_req_ts
            if self._last_req_ts > 0.0 and delta < self.min_interval_s:
                wait_s = self.min_interval_s - delta
                self._last_req_ts = now + wait_s
            else:
                self._last_req_ts = now
        if wait_s > 0.0:
            self.sleep_fn(wait_s)

    def _run_cached(
        self,
        cache_key: tuple[Any, ...],
        **scrape_kwargs: Any,
    ) -> dict[str, Any]:
        if self.cache_ttl_s > 0.0:
            now_mono = time.monotonic()
            with self._cache_lock:
                cached = self._cache.get(cache_key)
                if cached is not None and (now_mono - cached[0]) <= self.cache_ttl_s:
                    return copy.deepcopy(cached[1])

        self._pace_before_call()
        result = arxiv_client.scrape_arxiv(
            **scrape_kwargs,
            concurrency=5,
            page_delay_secs=self.page_delay_secs,
            timeout_s=self.timeout_s,
            http_get=self.http_get,
            sleep_fn=self.sleep_fn,
        )
        out = dict(result)
        out["count"] = len(out.get("records") or [])
        out["bulk_actor_url"] = APIFY_ACTOR_URL

        if self.cache_ttl_s > 0.0:
            with self._cache_lock:
                if len(self._cache) >= DEFAULT_CACHE_MAX:
                    oldest_key = min(self._cache, key=lambda k: self._cache[k][0])
                    self._cache.pop(oldest_key, None)
                self._cache[cache_key] = (time.monotonic(), copy.deepcopy(out))

        return out

    def search_arxiv_papers(
        self,
        *,
        query: str = "",
        categories: list[str] | None = None,
        author: str = "",
        sort_by: str = "submittedDate",
        with_code_only: bool = False,
        days_back: int = 0,
        include_crossref_citations: bool = False,
        limit: int = 10,
        max_limit_cap: int = CAP_ARXIV_MAX_ITEMS,
    ) -> dict[str, Any]:
        clean_query = _validate_str(query, default="", max_length=200, field="query")
        clean_cats = _validate_categories(categories, max_items=8)
        clean_author = _validate_str(author, default="", max_length=100, field="author")
        clean_sort = _validate_str(sort_by, default="submittedDate", max_length=32, field="sort_by") or "submittedDate"
        if clean_sort not in VALID_SORT_BY:
            raise ValueError("`sort_by` must be one of: 'submittedDate', 'relevance', 'lastUpdatedDate'.")
        clean_code = _validate_bool(with_code_only, default=False, field="with_code_only")
        clean_days = _validate_int(days_back, default=0, minimum=0, maximum=3650, field="days_back")
        clean_cites = _validate_bool(
            include_crossref_citations,
            default=False,
            field="include_crossref_citations",
        )
        clean_limit = _validate_int(limit, default=10, minimum=1, maximum=max_limit_cap, field="limit")

        cache_key = (
            "search",
            clean_query,
            tuple(clean_cats),
            clean_author,
            clean_sort,
            clean_code,
            clean_days,
            clean_cites,
            clean_limit,
        )
        return self._run_cached(
            cache_key,
            mode="search",
            query=clean_query,
            categories=clean_cats or None,
            author=clean_author,
            sort_by=clean_sort,
            with_code_only=clean_code,
            days_back=clean_days,
            include_crossref_citations=clean_cites,
            max_items=clean_limit,
        )

    def get_arxiv_category_latest(
        self,
        *,
        categories: list[str] | None = None,
        with_code_only: bool = False,
        days_back: int = 0,
        include_crossref_citations: bool = False,
        limit: int = 10,
        max_limit_cap: int = CAP_ARXIV_MAX_ITEMS,
    ) -> dict[str, Any]:
        clean_cats = _validate_categories(categories, max_items=8) if categories is not None else ["cs.AI"]
        if not clean_cats:
            clean_cats = ["cs.AI"]
        clean_code = _validate_bool(with_code_only, default=False, field="with_code_only")
        clean_days = _validate_int(days_back, default=0, minimum=0, maximum=3650, field="days_back")
        clean_cites = _validate_bool(
            include_crossref_citations,
            default=False,
            field="include_crossref_citations",
        )
        clean_limit = _validate_int(limit, default=10, minimum=1, maximum=max_limit_cap, field="limit")

        cache_key = (
            "category_latest",
            tuple(clean_cats),
            clean_code,
            clean_days,
            clean_cites,
            clean_limit,
        )
        return self._run_cached(
            cache_key,
            mode="category_latest",
            categories=clean_cats,
            sort_by="submittedDate",
            with_code_only=clean_code,
            days_back=clean_days,
            include_crossref_citations=clean_cites,
            max_items=clean_limit,
        )

    def lookup_arxiv_paper_citations(
        self,
        *,
        paper_ids: Any,
        include_crossref_citations: bool = True,
        limit: int = 10,
        max_limit_cap: int = CAP_ARXIV_MAX_ITEMS,
        max_ids_cap: int = 20,
    ) -> dict[str, Any]:
        clean_ids = _validate_paper_ids(paper_ids, max_items=max_ids_cap)
        clean_cites = _validate_bool(
            include_crossref_citations,
            default=True,
            field="include_crossref_citations",
        )
        clean_limit = _validate_int(limit, default=10, minimum=1, maximum=max_limit_cap, field="limit")

        cache_key = (
            "paper_ids",
            tuple(clean_ids),
            clean_cites,
            clean_limit,
        )
        return self._run_cached(
            cache_key,
            mode="paper_ids",
            paper_ids=clean_ids,
            include_crossref_citations=clean_cites,
            max_items=clean_limit,
        )

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "search_arxiv_papers":
            _validate_allowed_keys(
                arguments,
                frozenset(
                    {
                        "query",
                        "categories",
                        "author",
                        "sort_by",
                        "with_code_only",
                        "days_back",
                        "include_crossref_citations",
                        "limit",
                    }
                ),
                tool_name,
            )
            return self.search_arxiv_papers(
                query=arguments.get("query", ""),
                categories=arguments.get("categories"),
                author=arguments.get("author", ""),
                sort_by=arguments.get("sort_by", "submittedDate"),
                with_code_only=arguments.get("with_code_only", False),
                days_back=arguments.get("days_back", 0),
                include_crossref_citations=arguments.get("include_crossref_citations", False),
                limit=arguments.get("limit", 10),
                max_limit_cap=CAP_ARXIV_MAX_ITEMS,
            )

        if tool_name == "get_arxiv_category_latest":
            _validate_allowed_keys(
                arguments,
                frozenset(
                    {
                        "categories",
                        "with_code_only",
                        "days_back",
                        "include_crossref_citations",
                        "limit",
                    }
                ),
                tool_name,
            )
            return self.get_arxiv_category_latest(
                categories=arguments.get("categories"),
                with_code_only=arguments.get("with_code_only", False),
                days_back=arguments.get("days_back", 0),
                include_crossref_citations=arguments.get("include_crossref_citations", False),
                limit=arguments.get("limit", 10),
                max_limit_cap=CAP_ARXIV_MAX_ITEMS,
            )

        if tool_name == "lookup_arxiv_paper_citations":
            _validate_allowed_keys(
                arguments,
                frozenset({"paper_ids", "include_crossref_citations", "limit"}),
                tool_name,
            )
            return self.lookup_arxiv_paper_citations(
                paper_ids=arguments.get("paper_ids"),
                include_crossref_citations=arguments.get("include_crossref_citations", True),
                limit=arguments.get("limit", 10),
                max_limit_cap=CAP_ARXIV_MAX_ITEMS,
                max_ids_cap=20,
            )

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, payload: Any) -> dict[str, Any] | None:
        if not isinstance(payload, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: JSON-RPC message must be an object.")
        if payload.get("jsonrpc") != "2.0":
            return _mcp_jsonrpc_error(
                payload.get("id"),
                -32600,
                "Invalid Request: `jsonrpc` must be '2.0'.",
            )
        method = payload.get("method")
        if not isinstance(method, str) or not method:
            return _mcp_jsonrpc_error(
                payload.get("id"),
                -32600,
                "Invalid Request: `method` must be a non-empty string.",
            )

        has_id = "id" in payload
        req_id = payload.get("id")
        params = payload.get("params")
        if params is None:
            params = {}
        elif not isinstance(params, dict):
            return _mcp_jsonrpc_error(req_id if has_id else None, -32602, "Invalid params: expected JSON object.")

        if method == "notifications/initialized" or (method.startswith("notifications/") and not has_id):
            return None

        if method == "initialize":
            instructions = (
                f"arXiv-Radar Local Stdio MCP Server v{MCP_SERVER_VERSION} by R7Lab: zero-dependency "
                "arXiv Atom API research paper search, automatic GitHub/HuggingFace/project link extraction, "
                "venue/page comment parsing, daily category feeds, and Crossref DOI citation lookups. "
                "Tools: search_arxiv_papers, get_arxiv_category_latest, lookup_arxiv_paper_citations. "
                f"Web UI: {PUBLIC_BASE_URL} | Remote MCP: {REMOTE_MCP_URL} | "
                f"Paid x402 API: {X402_REST_URL} ($0.01) | Bulk Apify PPE: {APIFY_ACTOR_URL}"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(req_id, -32602, "Invalid params: `name` must be a non-empty string.")
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(req_id, -32602, "Invalid params: `arguments` must be a JSON object.")

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )
            except TimeoutError as exc:
                err_payload = {
                    "error": "tool_timeout",
                    "tool": tool_name,
                    "message": str(exc) or f"Tool `{tool_name}` exceeded {self.timeout_s}s timeout.",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": PUBLIC_BASE_URL,
                "github": GITHUB_REPO_URL,
                "bulk_unlimited_apify": APIFY_ACTOR_URL,
                "bulk_actor_apify": APIFY_ACTOR_URL,
                "x402_rest_api": X402_REST_URL,
                "open_source_mcp": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [{"type": "text", "text": json.dumps(envelope, ensure_ascii=False, indent=2)}],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(req_id if has_id else None, -32601, f"Method not found: {method}")


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    http_get: arxiv_client.HttpGetter = arxiv_client.default_http_get,
    sleep_fn: arxiv_client.SleepFn = time.sleep,
    timeout_s: float = DEFAULT_TOOL_TIMEOUT_S,
    page_delay_secs: float = DEFAULT_MIN_INTERVAL_S,
    min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
    cache_ttl_s: float = DEFAULT_CACHE_TTL_S,
) -> int:
    """Run arXiv-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = ArXivRadarRuntime(
        http_get=http_get,
        sleep_fn=sleep_fn,
        timeout_s=timeout_s,
        page_delay_secs=page_delay_secs,
        min_interval_s=min_interval_s,
        cache_ttl_s=cache_ttl_s,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table rendering
# ---------------------------------------------------------------------------


def _md_cell(val: Any, max_len: int = 56) -> str:
    text = "" if val is None else str(val).strip()
    if len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text.replace("|", "\\|").replace("\n", " ") or "—"


def render_cli_table(mode: str, data: dict[str, Any]) -> str:
    records = data.get("records") or []
    meta = data.get("meta") or {}

    header = (
        f"arXiv-Radar ({data.get('mode', mode)}) | Returned: {data['count']} | "
        f"With Code: {meta.get('withCodeCount', 0)} | Elapsed: {data['elapsed_sec']}s"
    )
    if mode == "paper_ids":
        lines = [header]
        if not records:
            lines.append("No arXiv papers found for the provided paper IDs.")
            return "\n".join(lines)
        lines.append("| arXiv ID | Cites | Venue | Code | Title |")
        lines.append("|---|---:|---|---|---|")
        for r in records:
            cites = "—" if r.get("citationCount") is None else str(r["citationCount"])
            code_str = (r.get("codeUrls") or [""])[0] if r.get("hasCode") else "—"
            lines.append(
                f"| {_md_cell(r.get('arxivId'), 18)} | {cites} | "
                f"{_md_cell(r.get('venueHint'), 18)} | {_md_cell(code_str, 34)} | "
                f"{_md_cell(r.get('title'), 52)} |"
            )
        return "\n".join(lines)

    lines = [header]
    if not records:
        lines.append("No arXiv papers matched the current filters.")
        return "\n".join(lines)
    lines.append("| arXiv ID | Cat | Published | Venue | Code | Title |")
    lines.append("|---|---|---|---|---|---|")
    for r in records:
        pub = (r.get("publishedAt") or "")[:10]
        code_str = (r.get("codeUrls") or [""])[0] if r.get("hasCode") else "—"
        lines.append(
            f"| {_md_cell(r.get('arxivId'), 16)} | {_md_cell(r.get('primaryCategory'), 10)} | "
            f"{_md_cell(pub, 10)} | {_md_cell(r.get('venueHint'), 16)} | "
            f"{_md_cell(code_str, 30)} | {_md_cell(r.get('title'), 48)} |"
        )
    return "\n".join(lines)


def _split_csv_arg(raw_values: list[str] | None) -> list[str]:
    if not raw_values:
        return []
    out: list[str] = []
    for entry in raw_values:
        for part in entry.split(","):
            cleaned = part.strip()
            if cleaned:
                out.append(cleaned)
    return out


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arxiv-radar",
        description=(
            "Zero-key arXiv paper search, GitHub/HuggingFace code link extraction, daily category feeds "
            "& Crossref DOI citations — pure Python stdlib CLI & MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=["search", "category_latest", "paper_ids"],
        default="search",
        help="CLI mode: search (default), category_latest, or paper_ids.",
    )
    parser.add_argument(
        "--query",
        default="",
        help="Keywords, quoted phrase, or explicit arXiv syntax for --mode search.",
    )
    parser.add_argument(
        "--categories",
        action="append",
        default=None,
        help="Comma-separated or repeated arXiv category codes (e.g. cs.AI,cs.CR).",
    )
    parser.add_argument(
        "--author",
        default="",
        help="Optional author name filter for --mode search.",
    )
    parser.add_argument(
        "--sort-by",
        choices=list(arxiv_client.VALID_SORT_BY),
        default="submittedDate",
        help="Sort order for --mode search (default: submittedDate).",
    )
    parser.add_argument(
        "--with-code-only",
        action="store_true",
        help="Keep only papers with extracted GitHub/HuggingFace/code URLs.",
    )
    parser.add_argument(
        "--days-back",
        type=int,
        default=0,
        help="Restrict to papers published within the last N days (0 = all time).",
    )
    parser.add_argument(
        "--paper-ids",
        action="append",
        default=None,
        help="Comma-separated or repeated arXiv IDs/URLs for --mode paper_ids.",
    )
    parser.add_argument(
        "--include-citations",
        dest="include_citations",
        action="store_true",
        default=None,
        help="Enrich DOI-bearing papers with Crossref citation counts (default: true in paper_ids, false otherwise).",
    )
    parser.add_argument(
        "--no-citations",
        dest="include_citations",
        action="store_false",
        help="Disable Crossref DOI citation enrichment.",
    )
    parser.add_argument(
        "--limit",
        "--max-items",
        dest="limit",
        type=int,
        default=10,
        help="Maximum papers to return (default: 10).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TOOL_TIMEOUT_S,
        help="Overall request timeout in seconds (default: 25.0).",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    http_get: arxiv_client.HttpGetter = arxiv_client.default_http_get,
    sleep_fn: arxiv_client.SleepFn = time.sleep,
    page_delay_secs: float = DEFAULT_MIN_INTERVAL_S,
    min_interval_s: float = DEFAULT_MIN_INTERVAL_S,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            http_get=http_get,
            sleep_fn=sleep_fn,
            timeout_s=args.timeout,
            page_delay_secs=page_delay_secs,
            min_interval_s=min_interval_s,
        )

    runtime = ArXivRadarRuntime(
        http_get=http_get,
        sleep_fn=sleep_fn,
        timeout_s=args.timeout,
        page_delay_secs=page_delay_secs,
        min_interval_s=min_interval_s,
        cache_ttl_s=0.0,
        transport="cli",
    )

    cats = _split_csv_arg(args.categories)
    pids = _split_csv_arg(args.paper_ids)

    try:
        if args.mode == "paper_ids":
            include_cites = True if args.include_citations is None else args.include_citations
            data = runtime.lookup_arxiv_paper_citations(
                paper_ids=pids,
                include_crossref_citations=include_cites,
                limit=args.limit,
                max_limit_cap=CLI_ARXIV_MAX_ITEMS,
                max_ids_cap=CLI_ARXIV_MAX_ITEMS,
            )
        elif args.mode == "category_latest":
            include_cites = bool(args.include_citations)
            data = runtime.get_arxiv_category_latest(
                categories=cats or ["cs.AI"],
                with_code_only=args.with_code_only,
                days_back=args.days_back,
                include_crossref_citations=include_cites,
                limit=args.limit,
                max_limit_cap=CLI_ARXIV_MAX_ITEMS,
            )
        else:
            include_cites = bool(args.include_citations)
            data = runtime.search_arxiv_papers(
                query=args.query,
                categories=cats or None,
                author=args.author,
                sort_by=args.sort_by,
                with_code_only=args.with_code_only,
                days_back=args.days_back,
                include_crossref_citations=include_cites,
                limit=args.limit,
                max_limit_cap=CLI_ARXIV_MAX_ITEMS,
            )
    except ValueError as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(args.mode, data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `arxiv-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())
