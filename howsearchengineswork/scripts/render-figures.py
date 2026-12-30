"""Regenerate every learning-site diagram, animation, and still."""

from pathlib import Path
from runpy import run_path


FIGURES = (
    "background-merger-bounds.py",
    "background-merger-inventory.py",
    "background-merger.py",
    "bm25-ranking.py",
    "concept-animations.py",
    "deletion-vector.py",
    "ingestion.py",
    "merge-segments.py",
    "metadata-files.py",
    "partitioning-loki.py",
    "partitioning-opensearch.py",
    "partitioning-quickwit.py",
    "partitioning-tantivy.py",
    "postings-intersection.py",
    "query-analysis.py",
    "query-execution.py",
    "query-workflow.py",
    "segment-layout.py",
    "segment-postings.py",
    "wand-trace.py",
)


if __name__ == "__main__":
    scripts = Path(__file__).resolve().parent
    for name in FIGURES:
        run_path(str(scripts / name), run_name="__main__")
