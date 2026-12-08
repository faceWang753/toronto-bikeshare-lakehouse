"""Retrieval over the project's own documentation.

The marts tell the agent *what* the numbers are; the documents tell it what they
*mean* (how "empty" is defined, why metrics are time-weighted, what the feed
does not cover). Chunks and their embeddings live in a small DuckDB file, and
search is cosine similarity over the stored vectors.

Without an API key the index is built with no embeddings and search falls back
to keyword overlap, so the tests and the tools still work offline.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Sequence
from pathlib import Path

import duckdb

SOURCES = ("README.md", "docs/data_dictionary.md")
EMBED_MODEL = os.environ.get("AGENT_EMBED_MODEL", "gemini-embedding-001")
Embedder = Callable[[Sequence[str]], list[list[float]]]


def index_path() -> str:
    return os.environ.get("AGENT_INDEX_PATH", "data/agent_index.duckdb")


def chunk_markdown(text: str, source: str, max_chars: int = 1200) -> list[dict]:
    """Split a Markdown document into chunks at headings, then by size."""
    chunks: list[dict] = []
    heading = source
    buffer: list[str] = []

    def flush() -> None:
        body = "\n".join(buffer).strip()
        buffer.clear()
        if not body:
            return
        paragraphs = re.split(r"\n\s*\n", body)
        piece = ""
        for paragraph in paragraphs:
            if piece and len(piece) + len(paragraph) > max_chars:
                chunks.append({"source": source, "heading": heading, "text": piece.strip()})
                piece = ""
            piece += paragraph + "\n\n"
        if piece.strip():
            chunks.append({"source": source, "heading": heading, "text": piece.strip()})

    in_code = False
    for line in text.splitlines():
        if line.startswith("```"):
            in_code = not in_code
        if not in_code and re.match(r"^#{1,4} ", line):
            flush()
            heading = line.lstrip("# ").strip()
            continue
        buffer.append(line)
    flush()
    return chunks


def gemini_embedder(task_type: str) -> Embedder:
    """Embed texts with the Gemini API (reads GEMINI_API_KEY or GOOGLE_API_KEY)."""
    from google import genai
    from google.genai import types

    client = genai.Client()

    def embed(texts: Sequence[str]) -> list[list[float]]:
        response = client.models.embed_content(
            model=EMBED_MODEL,
            contents=list(texts),
            config=types.EmbedContentConfig(task_type=task_type),
        )
        return [list(e.values) for e in response.embeddings]

    return embed


def have_api_key() -> bool:
    return bool(os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY"))


def build_index(root: str | Path = ".", embedder: Embedder | None = None) -> int:
    """(Re)build the document index. Returns the number of chunks stored."""
    root = Path(root)
    chunks: list[dict] = []
    for source in SOURCES:
        path = root / source
        if path.exists():
            chunks.extend(chunk_markdown(path.read_text(encoding="utf-8"), source))

    vectors: list[list[float] | None] = [None] * len(chunks)
    if embedder is not None and chunks:
        vectors = list(embedder([f"{c['heading']}\n{c['text']}" for c in chunks]))

    Path(index_path()).parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(index_path()) as con:
        con.execute(
            "create or replace table doc_chunks "
            "(chunk_id integer, source varchar, heading varchar, text varchar, "
            "embedding float[])"
        )
        con.executemany(
            "insert into doc_chunks values (?, ?, ?, ?, ?)",
            [(i, c["source"], c["heading"], c["text"], vectors[i]) for i, c in enumerate(chunks)],
        )
    return len(chunks)


def _keywords(text: str) -> set[str]:
    stop = {
        "the",
        "a",
        "an",
        "is",
        "are",
        "of",
        "to",
        "in",
        "and",
        "or",
        "how",
        "what",
        "why",
        "does",
        "do",
        "it",
        "for",
        "on",
        "at",
        "this",
        "that",
        "with",
        "be",
        "by",
    }
    return {w for w in re.findall(r"[a-z0-9_]+", text.lower()) if w not in stop and len(w) > 2}


def search(question: str, k: int = 4, embedder: Embedder | None = None) -> list[dict]:
    """Return the k chunks most relevant to the question."""
    if not Path(index_path()).exists():
        return []
    with duckdb.connect(index_path(), read_only=True) as con:
        embedded = con.execute(
            "select count(*) from doc_chunks where embedding is not null"
        ).fetchone()[0]
        if embedder is not None and embedded:
            vector = embedder([question])[0]
            rows = con.execute(
                "select source, heading, text, "
                "list_cosine_similarity(embedding, ?::float[]) as score "
                "from doc_chunks where embedding is not null "
                "order by score desc limit ?",
                [vector, k],
            ).fetchall()
            return [
                {"source": s, "heading": h, "text": t, "score": round(float(sc), 4)}
                for s, h, t, sc in rows
            ]
        rows = con.execute("select source, heading, text from doc_chunks").fetchall()

    wanted = _keywords(question)
    scored = []
    for source, heading, text in rows:
        overlap = len(wanted & _keywords(heading + " " + text))
        if overlap:
            scored.append((overlap / (len(wanted) or 1), source, heading, text))
    scored.sort(key=lambda r: r[0], reverse=True)
    return [
        {"source": s, "heading": h, "text": t, "score": round(sc, 4)} for sc, s, h, t in scored[:k]
    ]


def search_docs(question: str) -> dict:
    """Search the project documentation for definitions, design decisions and caveats.

    Use this for questions about what a metric means, how the pipeline works or
    what the data does not cover. Use run_sql for questions about the numbers.

    Args:
        question: What to look up, in plain English.

    Returns:
        A dict with key "passages": a list of {"source", "heading", "text", "score"}.
    """
    embedder = gemini_embedder("RETRIEVAL_QUERY") if have_api_key() else None
    return {"passages": search(question, embedder=embedder)}


if __name__ == "__main__":
    count = build_index(embedder=gemini_embedder("RETRIEVAL_DOCUMENT") if have_api_key() else None)
    mode = "with embeddings" if have_api_key() else "keyword-only (no API key)"
    print(f"indexed {count} chunks into {index_path()} ({mode})")
