# arXiv-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live arXiv-Radar](https://img.shields.io/badge/live-r7ai.xyz%2Farxiv-b91c1c)](https://r7ai.xyz/arxiv)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/arxiv/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/arxiv-radar/pkgs/container/arxiv-radar)
[![Zero Dependencies](https://img.shields.io/badge/deps-Python%203.12%20stdlib-22c55e)](pyproject.toml)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/arxiv-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/arxiv-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-arxiv-radar-ab9bd97e/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-arxiv-radar-ab9bd97e)


**Zero-Key arXiv Research Paper Search, Automatic GitHub/HuggingFace/Project Link Extraction, Daily Category Feeds & Crossref DOI Citations — Pure Python 3.12 Stdlib (Zero Pip Dependencies), CLI & MCP `2025-03-26` Server.**

- **Live Web & MCP Landing Page**: [https://r7ai.xyz/arxiv](https://r7ai.xyz/arxiv)
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/arxiv/api/mcp` *(Official MCP Registry: `io.github.R7lab/arxiv-radar`)*
- **Multi-Arch Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/arxiv-radar:1.0.0` *(or `:latest`)*
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/arxiv-papers` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, up to 1,000 papers/run)**: [apify.com/r7lab/arxiv-research-papers-scraper](https://apify.com/r7lab/arxiv-research-papers-scraper)

---

## Pure-Stdlib arXiv & Crossref Engine

arXiv-Radar runs with **zero external pip dependencies**, **zero API keys**, and `<45 MB` RAM footprint (`arxiv_client.py` + `arxiv_radar.py`, using only `urllib.request`, `xml.etree.ElementTree`, `re`, and `concurrent.futures`):

| Capability | Upstream Public API | Highlights |
|---|---|---|
| **Keyword, Author & Code-Repo Search** | `export.arxiv.org/api/query` (Atom XML) | Natural keywords, quoted phrases, explicit arXiv syntax (`ti:`, `au:`, `cat:`), category & recency (`days_back`) filters, plus `with_code_only=true` filtering for reproducible papers |
| **Daily Category Preprint Radar** | `export.arxiv.org/api/query` | Newest-first (`submittedDate` descending) streams across up to 8 categories (`cs.AI`, `cs.LG`, `cs.CL`, `cs.CR`, `stat.ML`, `quant-ph`, etc.) with polite `3.1s` pacing between paginated calls |
| **Automatic Code & Venue Extraction** | Abstract & `<arxiv:comment>` parsers | Extracts normalized GitHub, HuggingFace (`hf.co` -> `huggingface.co`), GitLab/Colab/Kaggle/Zenodo & project demo URLs, direct PDF/HTML5 links, `pageCount`, `figureCount`, `tableCount`, and `venueHint` (NeurIPS/ICLR/ICML/CVPR/CCS/PRL/etc.) |
| **Exact Paper IDs & Crossref Citations** | `api.crossref.org/works/{doi}` | Accepts new-style (`2401.00001v2`), legacy (`hep-th/9901001`), and `arxiv.org/abs|pdf|html/...` URLs; concurrently enriches DOI-bearing papers with `citationCount`, `crossrefPublisher`, `crossrefContainerTitle`, and `crossrefType` |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

arXiv-Radar implements **MCP `2025-03-26`** with full `annotations`, strict `inputSchema`, strict `outputSchema`, and dual `content` + `structuredContent` across both **Remote Streamable-HTTP** and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key MCP (`https://r7ai.xyz/arxiv/api/mcp`)

```bash
claude mcp add --transport http arxiv-radar https://r7ai.xyz/arxiv/api/mcp
```

Or add to Claude Desktop / Cursor config:

```json
{
  "mcpServers": {
    "arxiv-radar": {
      "url": "https://r7ai.xyz/arxiv/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/arxiv-radar:1.0.0`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys and no hourly rate limit:

```bash
docker run -i --rm ghcr.io/r7lab/arxiv-radar:1.0.0
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "arxiv-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/arxiv-radar:1.0.0"]
    }
  }
}
```

### Try Online on Glama

View the arXiv-Radar MCP server listing on [Glama (`R7lab/arxiv-radar`)](https://glama.ai/mcp/servers/R7lab/arxiv-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`search_arxiv_papers`** — Search the official arXiv Atom API by `query` (keywords, quoted phrases, or `ti:`/`au:`/`cat:` syntax), `categories` (up to 8), `author`, `sort_by` (`submittedDate`, `relevance`, `lastUpdatedDate`), `with_code_only`, `days_back`, optional `include_crossref_citations`, and `limit` (`1..20`).
2. **`get_arxiv_category_latest`** — Stream the newest submissions across one or more arXiv subject categories (`categories`, default `['cs.AI']`) ordered newest-first with automatic GitHub/HuggingFace link extraction, `with_code_only`, `days_back`, optional `include_crossref_citations`, and `limit` (`1..20`).
3. **`lookup_arxiv_paper_citations`** — Look up 1–20 exact arXiv paper IDs or `arxiv.org` URLs (`paper_ids`), enriching each paper with extracted code/project links, PDF/HTML5 URLs, venue/page metadata, and live Crossref REST API DOI citation counts (`include_crossref_citations`, default `true`).

---

## CLI Usage

Zero pip packages required — run directly with Python 3.11+:

```bash
# 1. Search arXiv papers with GitHub/HuggingFace code links
python3 arxiv_radar.py --mode search --query "world model" --categories cs.AI,cs.CV --with-code-only --limit 10

# 2. Stream latest daily preprints in AI + Cryptography
python3 arxiv_radar.py --mode category_latest --categories cs.AI,cs.CR --limit 10

# 3. Look up exact papers with live Crossref DOI citation counts (JSON output)
python3 arxiv_radar.py --mode paper_ids --paper-ids 1512.03385,1602.03837,https://arxiv.org/abs/1706.03762 --json

# 4. Run local MCP 2025-03-26 NDJSON stdio server
python3 arxiv_radar.py --stdio
```

Optional editable/console script install (`arxiv-radar` & `arxiv-radar-mcp`):

```bash
pip install --no-deps .
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (Pay-Per-Event, up to 1,000 papers/run)**: [https://apify.com/r7lab/arxiv-research-papers-scraper](https://apify.com/r7lab/arxiv-research-papers-scraper)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup, up to 50 papers/call)**: `POST https://r7ai.xyz/mcp/v1/arxiv-papers` ([x402scan](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Remote Hosted MCP & Web UI**: [https://r7ai.xyz/arxiv](https://r7ai.xyz/arxiv) (`https://r7ai.xyz/arxiv/api/mcp`)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab
