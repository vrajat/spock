#!/usr/bin/env python3
"""Convert Natural Questions (NQ-open) questions into a Spock query file.

Each question becomes one line, in file order:
    {"category":"NQ","q":"body:who body:sings body:...","top_k":10}

Semantics: what an OpenSearch `match` query on `body` does by default. The text is split into
terms the way Spock's own analyzer splits it (Unicode alphanumeric runs, lower case, tokens of
41 bytes or more dropped, no stop words, no stemming), and the terms are OR'ed with BM25. Spock
parses `q` with Tantivy's QueryParser, whose default operator is OR, so `body:a body:b` is the
union of the two terms. Every term is a lower-case alphanumeric word scoped to `body`, so no
parser syntax (quotes, colons, `-`, `+`, AND/OR/NOT, parentheses) can appear. A repeated word
is emitted once, as the parser counts it once. Questions with no usable term are dropped.

Source: the google-research-datasets/natural-questions repo, nq_open/NQ-open.<split>.jsonl
(one JSON object per line with a "question" field). By default the script downloads the train
and dev files (stdlib urllib) into --cache-dir and reads train first, then dev. Use --src with
local files or a directory holding them to skip the download.

    python3 nq-queries.py --out nq.jsonl [--limit 10000] [--shuffle --seed 1]

The stats (read, dropped and why, duplicates, terms per query) are printed to stderr.
"""
import argparse
import collections
import json
import os
import re
import sys
import tempfile
import urllib.request

BASE = "https://raw.githubusercontent.com/google-research-datasets/natural-questions/master/nq_open/"
SPLITS = ("train", "dev")
MAX_TOKEN_BYTES = 40  # Spock's analyzer drops tokens longer than this (src/format/schema.rs)
WORD = re.compile(r"[^\W_]+")  # runs of Unicode letters and digits, as Tantivy's SimpleTokenizer


def terms(question):
    """Distinct lower-case terms of the question in order, and the count of over-long tokens."""
    seen, out, long = set(), [], 0
    for tok in WORD.findall(question):
        if len(tok.encode()) > MAX_TOKEN_BYTES:  # dropped before lower casing, as in the analyzer
            long += 1
            continue
        tok = tok.lower()
        if tok not in seen:
            seen.add(tok)
            out.append(tok)
    return out, long


def fetch(split, cache_dir):
    name = f"NQ-open.{split}.jsonl"
    path = os.path.join(cache_dir, name)
    if not os.path.isfile(path):
        os.makedirs(cache_dir, exist_ok=True)
        print(f"downloading {BASE + name}", file=sys.stderr)
        fd, tmp = tempfile.mkstemp(dir=cache_dir)
        try:
            with os.fdopen(fd, "wb") as f, urllib.request.urlopen(BASE + name, timeout=120) as r:
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
    return path


def sources(args):
    if not args.src:
        return [fetch(s, args.cache_dir) for s in SPLITS]
    out = []
    for p in args.src:
        if os.path.isdir(p):
            out += [os.path.join(p, f"NQ-open.{s}.jsonl") for s in SPLITS]
        else:
            out.append(p)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="output JSONL path")
    ap.add_argument("--src", nargs="*", help="local NQ-open .jsonl files or a directory (default: download)")
    ap.add_argument("--cache-dir", default=os.path.join(tempfile.gettempdir(), "nq-open"),
                    help="where the download goes (default: a temp dir)")
    ap.add_argument("--limit", type=int, default=0, help="keep the first N converted queries (0: all)")
    ap.add_argument("--shuffle", action="store_true", help="shuffle the questions (default: keep file order)")
    ap.add_argument("--seed", type=int, default=1, help="shuffle seed")
    ap.add_argument("--field", default="body", help="field the terms are scoped to")
    ap.add_argument("--top-k", type=int, default=10)
    args = ap.parse_args()

    questions = []
    for path in sources(args):
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    questions.append(json.loads(line)["question"])
    read = len(questions)
    if args.shuffle:
        import random
        random.Random(args.seed).shuffle(questions)

    dropped = collections.Counter()
    sizes = collections.Counter()
    distinct, long_tokens, kept = set(), 0, 0
    with open(args.out, "w", encoding="utf-8") as out:
        for qtext in questions:
            ts, long = terms(qtext)
            long_tokens += long
            if not ts:
                dropped["no usable term"] += 1
                continue
            q = " ".join(f"{args.field}:{t}" for t in ts)
            distinct.add(q)
            sizes[len(ts)] += 1
            out.write(json.dumps({"category": "NQ", "q": q, "top_k": args.top_k}, ensure_ascii=False) + "\n")
            kept += 1
            if args.limit and kept >= args.limit:
                break
    print(json.dumps({"read": read, "written": kept, "dropped": dict(dropped),
                      "dropped_total": sum(dropped.values()), "tokens_over_40_bytes": long_tokens,
                      "distinct_queries": len(distinct),
                      "terms_per_query": dict(sorted(sizes.items()))}), file=sys.stderr)


if __name__ == "__main__":
    main()
