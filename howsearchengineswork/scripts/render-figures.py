"""Regenerate every learning-site diagram, animation, and still."""

from pathlib import Path
from runpy import run_path


FIGURES = (
    "bm25-ranking.py",
    "concept-animations.py",
    "deletion-vector.py",
    "merge-segments.py",
    "metadata-files.py",
    "postings-intersection.py",
    "query-execution.py",
    "segment-layout.py",
    "segment-postings.py",
    "write-execution.py",
)


if __name__ == "__main__":
    scripts = Path(__file__).resolve().parent
    for name in FIGURES:
        run_path(str(scripts / name), run_name="__main__")
