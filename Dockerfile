FROM python:3.12-slim

LABEL io.modelcontextprotocol.server.name="io.github.R7lab/arxiv-radar" \
      org.opencontainers.image.title="arXiv-Radar MCP Server" \
      org.opencontainers.image.description="Zero-key arXiv paper search, GitHub/HF code link extraction, daily category feeds & Crossref DOI citations MCP server" \
      org.opencontainers.image.url="https://r7ai.xyz/arxiv" \
      org.opencontainers.image.source="https://github.com/R7lab/arxiv-radar" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY LICENSE arxiv_client.py arxiv_radar.py /app/

RUN useradd --system --no-create-home --uid 10001 appuser && \
    chown -R 10001:10001 /app

USER 10001:10001

ENTRYPOINT ["python3", "arxiv_radar.py", "--stdio"]
CMD []
