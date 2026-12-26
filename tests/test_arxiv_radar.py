"""Comprehensive offline unit tests for arXiv-Radar (pure-stdlib client, MCP 2025-03-26 & CLI)."""

from __future__ import annotations

import io
import json
from pathlib import Path
import unittest
from typing import Any

import arxiv_client
import arxiv_radar

REPO_ROOT = Path(__file__).resolve().parent.parent

SAMPLE_ATOM_FEED = """<?xml version='1.0' encoding='UTF-8'?>
<feed xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom"
      xmlns="http://www.w3.org/2005/Atom">
  <title>arXiv Query</title>
  <opensearch:totalResults>42</opensearch:totalResults>
  <opensearch:startIndex>0</opensearch:startIndex>
  <opensearch:itemsPerPage>3</opensearch:itemsPerPage>
  <entry>
    <id>http://arxiv.org/abs/2612.39129v1</id>
    <title>Visual Coding: From Human Intent to
      Executable Visual Artifacts</title>
    <published>2026-12-24T17:00:00Z</published>
    <updated>2026-12-24T17:00:00Z</updated>
    <summary>Visual coding translates human intent into visual artifacts.
      Model weights are released at https://hf.co/r7lab/visual-coder-7b and
      interactive demo at https://visual-coding.github.io/demo/.</summary>
    <arxiv:comment>62 pages, 14 figures, 11 tables. Accepted at NeurIPS 2026. GitHub repository: https://github.com/micky-li-hd/visual-coding-survey.</arxiv:comment>
    <arxiv:primary_category term="cs.AI"/>
    <category term="cs.AI" scheme="http://arxiv.org/schemas/atom"/>
    <category term="cs.CV" scheme="http://arxiv.org/schemas/atom"/>
    <author>
      <name>Alice Chen</name>
      <arxiv:affiliation>MIT CSAIL</arxiv:affiliation>
    </author>
    <author>
      <name>Bob Patel</name>
    </author>
  </entry>
  <entry>
    <id>http://arxiv.org/abs/2612.40000v2</id>
    <title>Pure Theory of Attention Convergence</title>
    <published>2026-12-23T12:00:00Z</published>
    <updated>2026-12-24T08:00:00Z</updated>
    <summary>We prove tight convergence bounds for multi-head self-attention without empirical code releases.</summary>
    <arxiv:comment>28 pages, 3 figures</arxiv:comment>
    <arxiv:primary_category term="cs.LG"/>
    <category term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>
    <category term="stat.ML" scheme="http://arxiv.org/schemas/atom"/>
    <author><name>Clara Zhou</name></author>
  </entry>
  <entry>
    <id>http://arxiv.org/abs/1602.03837v1</id>
    <title>Observation of Gravitational Waves from a Binary Black Hole Merger</title>
    <published>2016-02-11T15:00:00Z</published>
    <updated>2016-02-11T15:00:00Z</updated>
    <summary>Direct detection of gravitational waves. Code mirror at gitlab.com/ligo/gw150914-tools.</summary>
    <arxiv:doi>10.1103/PhysRevLett.116.061102</arxiv:doi>
    <arxiv:journal_ref>Phys. Rev. Lett. 116, 061102 (2016)</arxiv:journal_ref>
    <arxiv:primary_category term="gr-qc"/>
    <category term="gr-qc" scheme="http://arxiv.org/schemas/atom"/>
    <author><name>LIGO Scientific Collaboration</name></author>
  </entry>
</feed>
"""

SAMPLE_PAGE_1 = """<?xml version='1.0' encoding='UTF-8'?>
<feed xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom"
      xmlns="http://www.w3.org/2005/Atom">
  <opensearch:totalResults>4</opensearch:totalResults>
  <opensearch:startIndex>0</opensearch:startIndex>
  <opensearch:itemsPerPage>2</opensearch:itemsPerPage>
  <entry>
    <id>http://arxiv.org/abs/2612.10001v1</id>
    <title>Theory Paper One</title>
    <published>2026-12-25T10:00:00Z</published>
    <updated>2026-12-25T10:00:00Z</updated>
    <summary>No code here.</summary>
    <arxiv:primary_category term="cs.AI"/>
    <author><name>Author One</name></author>
  </entry>
  <entry>
    <id>http://arxiv.org/abs/2612.10002v1</id>
    <title>Theory Paper Two</title>
    <published>2026-12-25T09:00:00Z</published>
    <updated>2026-12-25T09:00:00Z</updated>
    <summary>Still no code here.</summary>
    <arxiv:primary_category term="cs.AI"/>
    <author><name>Author Two</name></author>
  </entry>
</feed>
"""

SAMPLE_PAGE_2 = """<?xml version='1.0' encoding='UTF-8'?>
<feed xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom"
      xmlns="http://www.w3.org/2005/Atom">
  <opensearch:totalResults>4</opensearch:totalResults>
  <opensearch:startIndex>2</opensearch:startIndex>
  <opensearch:itemsPerPage>2</opensearch:itemsPerPage>
  <entry>
    <id>http://arxiv.org/abs/2612.10003v1</id>
    <title>Open Source Agent Benchmark</title>
    <published>2026-12-25T08:00:00Z</published>
    <updated>2026-12-25T08:00:00Z</updated>
    <summary>Code at https://github.com/r7lab/agent-bench.</summary>
    <arxiv:primary_category term="cs.AI"/>
    <author><name>Author Three</name></author>
  </entry>
</feed>
"""

SAMPLE_ERROR_AND_VALID_FEED = """<?xml version='1.0' encoding='UTF-8'?>
<feed xmlns:opensearch="http://a9.com/-/spec/opensearch/1.1/"
      xmlns:arxiv="http://arxiv.org/schemas/atom"
      xmlns="http://www.w3.org/2005/Atom">
  <opensearch:totalResults>2</opensearch:totalResults>
  <opensearch:startIndex>0</opensearch:startIndex>
  <opensearch:itemsPerPage>2</opensearch:itemsPerPage>
  <entry>
    <id>http://arxiv.org/api/errors#incorrect_id_format_for_bad</id>
    <title>Error</title>
    <summary>incorrect id format for bad</summary>
  </entry>
  <entry>
    <id>http://arxiv.org/abs/1706.03762v7</id>
    <title>Attention Is All You Need</title>
    <published>2017-06-12T17:57:34Z</published>
    <updated>2023-08-02T00:41:18Z</updated>
    <summary>The dominant sequence transduction models are based on attention. Implementation at https://github.com/tensorflow/tensor2tensor.</summary>
    <arxiv:comment>15 pages, 5 figures. NeurIPS 2017.</arxiv:comment>
    <arxiv:primary_category term="cs.CL"/>
    <category term="cs.CL" scheme="http://arxiv.org/schemas/atom"/>
    <category term="cs.LG" scheme="http://arxiv.org/schemas/atom"/>
    <author><name>Ashish Vaswani</name></author>
  </entry>
</feed>
"""

SAMPLE_CROSSREF_JSON = json.dumps(
    {
        "status": "ok",
        "message": {
            "is-referenced-by-count": 12269,
            "publisher": "American Physical Society (APS)",
            "container-title": ["Physical Review Letters"],
            "type": "journal-article",
        },
    }
)


def _mock_http_default(
    url: str,
    params: dict[str, Any] | None,
    headers: dict[str, str],
    timeout_s: float,
) -> arxiv_client.HttpGetResult:
    if url.startswith(arxiv_client.ARXIV_API_URL):
        if params and "id_list" in params and "1706.03762" in str(params["id_list"]):
            return 200, SAMPLE_ERROR_AND_VALID_FEED, {}
        return 200, SAMPLE_ATOM_FEED, {}
    if url.startswith(arxiv_client.CROSSREF_API_BASE):
        if "10.1103/PhysRevLett.116.061102" in url:
            return 200, SAMPLE_CROSSREF_JSON, {}
        return 404, "{}", {}
    return 404, "", {}


class TestArXivClientParsers(unittest.TestCase):
    def test_parse_arxiv_id_variants(self) -> None:
        self.assertEqual(arxiv_client.parse_arxiv_id("2401.00001"), "2401.00001")
        self.assertEqual(arxiv_client.parse_arxiv_id("1706.03762v7"), "1706.03762v7")
        self.assertEqual(arxiv_client.parse_arxiv_id("arXiv:2612.41455v1"), "2612.41455v1")
        self.assertEqual(arxiv_client.parse_arxiv_id("https://arxiv.org/abs/1706.03762"), "1706.03762")
        self.assertEqual(arxiv_client.parse_arxiv_id("https://arxiv.org/pdf/2401.00001v2.pdf"), "2401.00001v2")
        self.assertEqual(arxiv_client.parse_arxiv_id("https://arxiv.org/html/2401.00001v1#S1"), "2401.00001v1")
        self.assertEqual(arxiv_client.parse_arxiv_id("http://export.arxiv.org/abs/hep-th/9901001v3"), "hep-th/9901001v3")
        self.assertEqual(arxiv_client.parse_arxiv_id("math.GT/0309136"), "math.GT/0309136")
        self.assertIsNone(arxiv_client.parse_arxiv_id(""))
        self.assertIsNone(arxiv_client.parse_arxiv_id("not-an-arxiv-id"))
        self.assertIsNone(arxiv_client.parse_arxiv_id(True))

    def test_split_arxiv_id_version(self) -> None:
        self.assertEqual(arxiv_client.split_arxiv_id_version("1706.03762v7"), ("1706.03762", 7))
        self.assertEqual(arxiv_client.split_arxiv_id_version("2401.00001"), ("2401.00001", None))
        self.assertEqual(arxiv_client.split_arxiv_id_version("hep-th/9901001v3"), ("hep-th/9901001", 3))

    def test_normalize_categories(self) -> None:
        self.assertEqual(
            arxiv_client.normalize_categories(["cat:cs.AI", "cs.LG", "cs.ai", "q-fin.TR", "bad cat!"]),
            ["cs.AI", "cs.LG", "q-fin.TR"],
        )
        self.assertEqual(arxiv_client.normalize_categories("cs.CL, stat.ML"), ["cs.CL", "stat.ML"])
        self.assertTrue(arxiv_client.is_valid_category("cs.AI"))
        self.assertTrue(arxiv_client.is_valid_category("cat:quant-ph"))
        self.assertFalse(arxiv_client.is_valid_category("bad cat!"))

    def test_build_search_query(self) -> None:
        self.assertEqual(
            arxiv_client.build_search_query(query="LLM agents", categories=["cs.AI", "cs.LG"]),
            "(all:LLM AND all:agents) AND (cat:cs.AI OR cat:cs.LG)",
        )
        self.assertEqual(
            arxiv_client.build_search_query(query='"world models" diffusion', search_field="ti", author="Yann LeCun"),
            '(ti:"world models" AND ti:diffusion) AND au:"Yann LeCun"',
        )
        self.assertEqual(
            arxiv_client.build_search_query(query='ti:"sparse autoencoder" AND abs:circuits', categories=["cs.LG"]),
            '(ti:"sparse autoencoder" AND abs:circuits) AND cat:cs.LG',
        )
        self.assertEqual(arxiv_client.build_search_query(categories=["cs.CR"]), "cat:cs.CR")

    def test_extract_paper_links_classification(self) -> None:
        summary = (
            "Code: http://github.com/R7lab/world-agent.git, "
            "weights: https://hf.co/R7lab/world-agent-7b), "
            "demo: https://world-agent.github.io/ (see https://arxiv.org/abs/2612.00001 and https://doi.org/10.1000/xyz)."
        )
        comment = "Mirrored on gitlab.com/r7lab/world-agent and https://colab.research.google.com/drive/abc123."
        links = arxiv_client.extract_paper_links(summary, comment)
        self.assertEqual(links["githubUrls"], ["https://github.com/R7lab/world-agent"])
        self.assertEqual(links["huggingfaceUrls"], ["https://huggingface.co/R7lab/world-agent-7b"])
        self.assertEqual(
            links["otherCodeUrls"],
            [
                "https://colab.research.google.com/drive/abc123",
                "https://gitlab.com/r7lab/world-agent",
            ],
        )
        self.assertEqual(links["projectUrls"], ["https://world-agent.github.io/"])
        self.assertEqual(len(links["codeUrls"]), 4)

    def test_extract_comment_metadata(self) -> None:
        meta = arxiv_client.extract_comment_metadata("62 pages, 14 figures, 11 tables. Accepted at ICSE 2027.")
        self.assertEqual(meta["pageCount"], 62)
        self.assertEqual(meta["figureCount"], 14)
        self.assertEqual(meta["tableCount"], 11)
        self.assertEqual(meta["venueHint"], "ICSE 2027")

        meta2 = arxiv_client.extract_comment_metadata("15 pages, 5 figures", "Phys. Rev. Lett. 116, 061102 (2016)")
        self.assertEqual(meta2["pageCount"], 15)
        self.assertEqual(meta2["figureCount"], 5)
        self.assertIsNone(meta2["tableCount"])
        self.assertEqual(meta2["venueHint"], "Phys. Rev. Lett.")

    def test_parse_arxiv_atom_feed(self) -> None:
        parsed = arxiv_client.parse_arxiv_atom_feed(
            SAMPLE_ATOM_FEED,
            mode="search",
            scraped_at="2026-12-26T04:00:00Z",
        )
        self.assertEqual(parsed["totalResults"], 42)
        self.assertEqual(len(parsed["papers"]), 3)

        p0 = parsed["papers"][0]
        self.assertEqual(p0["arxivId"], "2612.39129v1")
        self.assertEqual(p0["baseId"], "2612.39129")
        self.assertEqual(p0["version"], 1)
        self.assertEqual(p0["authors"], ["Alice Chen", "Bob Patel"])
        self.assertEqual(p0["affiliations"], ["MIT CSAIL"])
        self.assertEqual(p0["pdfUrl"], "https://arxiv.org/pdf/2612.39129v1")
        self.assertEqual(p0["htmlUrl"], "https://arxiv.org/html/2612.39129v1")
        self.assertTrue(p0["hasCode"])
        self.assertTrue(p0["hasProjectPage"])
        self.assertEqual(p0["githubUrls"], ["https://github.com/micky-li-hd/visual-coding-survey"])
        self.assertEqual(p0["huggingfaceUrls"], ["https://huggingface.co/r7lab/visual-coder-7b"])
        self.assertEqual(p0["projectUrls"], ["https://visual-coding.github.io/demo"])
        self.assertEqual(p0["venueHint"], "NeurIPS 2026")

        p2 = parsed["papers"][2]
        self.assertEqual(p2["doi"], "10.1103/PhysRevLett.116.061102")
        self.assertEqual(p2["doiUrl"], "https://doi.org/10.1103/PhysRevLett.116.061102")

    def test_parse_feed_skips_error_pseudo_entry(self) -> None:
        parsed = arxiv_client.parse_arxiv_atom_feed(
            SAMPLE_ERROR_AND_VALID_FEED,
            mode="paper_ids",
            scraped_at="2026-12-26T04:00:00Z",
        )
        self.assertEqual(len(parsed["papers"]), 1)
        self.assertEqual(parsed["papers"][0]["arxivId"], "1706.03762v7")
        self.assertEqual(len(parsed["errors"]), 1)


class TestArXivClientModesAndPacing(unittest.TestCase):
    def test_search_with_code_only_and_crossref(self) -> None:
        res = arxiv_client.scrape_arxiv(
            mode="search",
            query="visual coding",
            categories=["cs.AI"],
            with_code_only=True,
            include_crossref_citations=True,
            max_items=5,
            page_delay_secs=0.0,
            http_get=_mock_http_default,
        )
        self.assertEqual(res["mode"], "search")
        self.assertEqual(len(res["records"]), 2)
        self.assertTrue(all(r["hasCode"] for r in res["records"]))
        self.assertEqual(res["records"][1]["citationCount"], 12269)
        self.assertEqual(res["records"][1]["crossrefPublisher"], "American Physical Society (APS)")
        self.assertEqual(res["meta"]["doiCandidates"], 1)
        self.assertEqual(res["meta"]["crossrefEnriched"], 1)

    def test_polite_pacing_between_paginated_calls(self) -> None:
        sleeps: list[float] = []
        calls = {"count": 0}

        def paginated_http(
            url: str,
            params: dict[str, Any] | None,
            headers: dict[str, str],
            timeout_s: float,
        ) -> arxiv_client.HttpGetResult:
            calls["count"] += 1
            start = int((params or {}).get("start", 0))
            if start == 0:
                return 200, SAMPLE_PAGE_1, {}
            return 200, SAMPLE_PAGE_2, {}

        # Force pagination by requiring code-only match across 2 pages where page 1 has 2 non-code entries
        # and totalResults=4, and monkeypatching ARXIV_MAX_PAGE_SIZE=2 temporarily.
        orig_max = arxiv_client.ARXIV_MAX_PAGE_SIZE
        try:
            arxiv_client.ARXIV_MAX_PAGE_SIZE = 2
            res = arxiv_client.scrape_arxiv(
                mode="category_latest",
                categories=["cs.AI"],
                with_code_only=True,
                max_items=1,
                page_delay_secs=3.1,
                http_get=paginated_http,
                sleep_fn=sleeps.append,
            )
        finally:
            arxiv_client.ARXIV_MAX_PAGE_SIZE = orig_max

        self.assertEqual(calls["count"], 2)
        self.assertEqual(sleeps, [3.1])
        self.assertEqual(len(res["records"]), 1)
        self.assertEqual(res["records"][0]["arxivId"], "2612.10003v1")

    def test_retry_on_http_429_respects_retry_after(self) -> None:
        sleeps: list[float] = []
        attempts = {"n": 0}

        def flaky_http(
            url: str,
            params: dict[str, Any] | None,
            headers: dict[str, str],
            timeout_s: float,
        ) -> arxiv_client.HttpGetResult:
            attempts["n"] += 1
            if attempts["n"] == 1:
                return 429, "rate limited", {"retry-after": "3"}
            return 200, SAMPLE_ATOM_FEED, {}

        res = arxiv_client.scrape_arxiv(
            mode="category_latest",
            categories=["cs.AI"],
            max_items=2,
            page_delay_secs=3.1,
            http_get=flaky_http,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(attempts["n"], 2)
        self.assertEqual(sleeps, [3.0])
        self.assertEqual(len(res["records"]), 2)


class TestArXivRadarMCPProtocol(unittest.TestCase):
    def _runtime(self, http_get: arxiv_client.HttpGetter = _mock_http_default) -> arxiv_radar.ArXivRadarRuntime:
        return arxiv_radar.ArXivRadarRuntime(
            http_get=http_get,
            sleep_fn=lambda _: None,
            page_delay_secs=0.0,
            min_interval_s=0.0,
            cache_ttl_s=0.0,
            transport="stdio",
        )

    def test_glama_grade_a_metadata_and_schemas(self) -> None:
        self.assertEqual(len(arxiv_radar.MCP_TOOL_DEFINITIONS), 3)
        expected_names = [
            "search_arxiv_papers",
            "get_arxiv_category_latest",
            "lookup_arxiv_paper_citations",
        ]
        self.assertEqual([t["name"] for t in arxiv_radar.MCP_TOOL_DEFINITIONS], expected_names)

        for tool in arxiv_radar.MCP_TOOL_DEFINITIONS:
            desc = tool["description"]
            self.assertIn("invalid_arguments", desc)
            self.assertIn("tool_execution_error", desc)
            self.assertIn("tool_timeout", desc)
            self.assertIn("https://apify.com/r7lab/arxiv-research-papers-scraper", desc)
            self.assertIn("https://r7ai.xyz/mcp/v1/arxiv-papers", desc)

            ann = tool["annotations"]
            self.assertTrue(ann["readOnlyHint"])
            self.assertFalse(ann["destructiveHint"])
            self.assertTrue(ann["idempotentHint"])
            self.assertTrue(ann["openWorldHint"])
            self.assertTrue(ann["title"])

            self.assertFalse(tool["inputSchema"]["additionalProperties"])
            self.assertEqual(tool["outputSchema"]["required"], ["tool", "data", "_meta"])

    def test_stdio_initialize_ping_list_and_all_three_tools(self) -> None:
        requests = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "ping"},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "search_arxiv_papers",
                    "arguments": {
                        "query": "visual coding",
                        "categories": ["cs.AI"],
                        "with_code_only": True,
                        "include_crossref_citations": True,
                        "limit": 5,
                    },
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "get_arxiv_category_latest",
                    "arguments": {"categories": ["cs.AI", "cs.CR"], "limit": 2},
                },
            },
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "lookup_arxiv_paper_citations",
                    "arguments": {
                        "paper_ids": ["https://arxiv.org/abs/1602.03837v1"],
                        "include_crossref_citations": True,
                        "limit": 5,
                    },
                },
            },
        ]
        stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
        stdout = io.StringIO()

        rc = arxiv_radar.run_stdio_mcp(
            stdin=stdin,
            stdout=stdout,
            http_get=_mock_http_default,
            sleep_fn=lambda _: None,
            page_delay_secs=0.0,
            min_interval_s=0.0,
            cache_ttl_s=0.0,
        )
        self.assertEqual(rc, 0)
        responses = [json.loads(line) for line in stdout.getvalue().strip().splitlines()]
        # Notification emits no response -> 6 responses total.
        self.assertEqual(len(responses), 6)

        init_res = responses[0]["result"]
        self.assertEqual(init_res["protocolVersion"], "2025-03-26")
        self.assertEqual(init_res["serverInfo"]["name"], "arxiv-radar")

        self.assertEqual(responses[1]["result"], {})
        self.assertEqual(len(responses[2]["result"]["tools"]), 3)

        # Tool 1: search_arxiv_papers
        r4 = responses[3]["result"]
        self.assertFalse(r4["isError"])
        self.assertEqual(r4["structuredContent"]["tool"], "search_arxiv_papers")
        self.assertEqual(r4["structuredContent"]["data"]["mode"], "search")
        self.assertEqual(r4["structuredContent"]["data"]["count"], 2)
        self.assertEqual(
            json.loads(r4["content"][0]["text"]),
            r4["structuredContent"],
        )

        # Tool 2: get_arxiv_category_latest
        r5 = responses[4]["result"]
        self.assertFalse(r5["isError"])
        self.assertEqual(r5["structuredContent"]["data"]["mode"], "category_latest")
        self.assertEqual(r5["structuredContent"]["data"]["count"], 2)

        # Tool 3: lookup_arxiv_paper_citations
        r6 = responses[5]["result"]
        self.assertFalse(r6["isError"])
        self.assertEqual(r6["structuredContent"]["data"]["mode"], "paper_ids")
        self.assertEqual(r6["structuredContent"]["data"]["count"], 1)
        self.assertEqual(r6["structuredContent"]["data"]["records"][0]["citationCount"], 12269)

    def test_error_modes_validation_upstream_and_timeout(self) -> None:
        rt = self._runtime()

        # Unknown key -> invalid_arguments
        resp = rt.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "search_arxiv_papers", "arguments": {"bogus": 1}},
            }
        )
        assert resp is not None
        self.assertTrue(resp["result"]["isError"])
        self.assertEqual(json.loads(resp["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Invalid category -> invalid_arguments
        resp_cat = rt.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {"name": "get_arxiv_category_latest", "arguments": {"categories": ["bad cat!"]}},
            }
        )
        assert resp_cat is not None
        self.assertTrue(resp_cat["result"]["isError"])
        self.assertEqual(json.loads(resp_cat["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Missing paper_ids -> invalid_arguments
        resp_pid = rt.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {"name": "lookup_arxiv_paper_citations", "arguments": {}},
            }
        )
        assert resp_pid is not None
        self.assertTrue(resp_pid["result"]["isError"])
        self.assertEqual(json.loads(resp_pid["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Upstream error -> tool_execution_error
        def err_http(*_args: Any) -> arxiv_client.HttpGetResult:
            return 503, "Service Unavailable", {}

        rt_err = self._runtime(http_get=err_http)
        resp_up = rt_err.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {"name": "search_arxiv_papers", "arguments": {"query": "test"}},
            }
        )
        assert resp_up is not None
        self.assertTrue(resp_up["result"]["isError"])
        self.assertEqual(json.loads(resp_up["result"]["content"][0]["text"])["error"], "tool_execution_error")

        # Timeout -> tool_timeout
        def timeout_http(*_args: Any) -> arxiv_client.HttpGetResult:
            raise TimeoutError("simulated timeout")

        rt_to = self._runtime(http_get=timeout_http)
        resp_to = rt_to.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 14,
                "method": "tools/call",
                "params": {"name": "search_arxiv_papers", "arguments": {"query": "test"}},
            }
        )
        assert resp_to is not None
        self.assertTrue(resp_to["result"]["isError"])
        self.assertEqual(json.loads(resp_to["result"]["content"][0]["text"])["error"], "tool_timeout")

    def test_cli_modes_json_and_table(self) -> None:
        out_json = io.StringIO()
        err_json = io.StringIO()
        rc = arxiv_radar.main(
            [
                "--mode",
                "paper_ids",
                "--paper-ids",
                "1602.03837v1",
                "--json",
            ],
            http_get=_mock_http_default,
            sleep_fn=lambda _: None,
            page_delay_secs=0.0,
            min_interval_s=0.0,
            stdout=out_json,
            stderr=err_json,
        )
        self.assertEqual(rc, 0, err_json.getvalue())
        payload = json.loads(out_json.getvalue())
        self.assertEqual(payload["mode"], "paper_ids")
        self.assertEqual(payload["count"], 1)
        self.assertEqual(payload["records"][0]["citationCount"], 12269)

        out_tbl = io.StringIO()
        rc2 = arxiv_radar.main(
            ["--mode", "category_latest", "--categories", "cs.AI,cs.CR", "--limit", "2"],
            http_get=_mock_http_default,
            sleep_fn=lambda _: None,
            page_delay_secs=0.0,
            min_interval_s=0.0,
            stdout=out_tbl,
            stderr=io.StringIO(),
        )
        self.assertEqual(rc2, 0)
        self.assertIn("arXiv-Radar (category_latest)", out_tbl.getvalue())
        self.assertIn("2612.39129v1", out_tbl.getvalue())

    def test_registry_and_glama_metadata_files(self) -> None:
        server_json = json.loads((REPO_ROOT / "server.json").read_text(encoding="utf-8"))
        self.assertEqual(server_json["name"], "io.github.R7lab/arxiv-radar")
        self.assertLessEqual(len(server_json["title"]), 63)
        self.assertLessEqual(len(server_json["description"]), 100)
        self.assertEqual(server_json["remotes"][0]["url"], "https://r7ai.xyz/arxiv/api/mcp")
        self.assertEqual(server_json["packages"][0]["identifier"], "ghcr.io/r7lab/arxiv-radar:1.0.0")

        glama_json = json.loads((REPO_ROOT / "glama.json").read_text(encoding="utf-8"))
        self.assertEqual(glama_json["maintainers"], ["R7lab"])


if __name__ == "__main__":
    unittest.main()
