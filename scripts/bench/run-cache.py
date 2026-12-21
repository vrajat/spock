#!/usr/bin/env python3
"""Run livebench cache comparisons (memory, foyer: Foyer without and with a disk tier) against an S3 endpoint.

The dataset is loaded once per segment count (`livebench --load-only`); the index URL is kept in
`<out>/index-<segments>.url` and reused by later runs and later invocations. Write runs load a
fresh index each time, because they commit to it. Modes (pick one):
  --qps 12,48,192     static fixed-arrival waves
  --write-every N...  steps with commits (replays the staged change file; smoke uses synthetic edits)
  --restart           fresh processes with an empty and a populated cache directory
  (none)              read-only steps with first-pass and steady-state rows
Options after `--` go to livebench (e.g. --memory-mib 32 --ssd-mib 4096 --repeats 3).
"""
import argparse
import re
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin", type=Path, default=Path("target/release/spock-bench"))
    parser.add_argument("--root", required=True, help="Dedicated benchmark bucket or prefix")
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="Directory for raw JSON and index URLs")
    parser.add_argument("--segments", type=int, nargs="+", default=[8])
    parser.add_argument("--variants", default="memory,foyer")
    parser.add_argument("--repeats", type=int, default=3)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write-every", type=int, nargs="+")
    mode.add_argument("--qps", help="Comma-separated offered rates")
    mode.add_argument("--restart", action="store_true")
    parser.add_argument("--latency-note", default="", help="Proxy flags to record, e.g. 'p50=25ms p99=100ms 80MiB/s'")
    parser.add_argument("bench_options", nargs=argparse.REMAINDER,
                        help="Extra livebench options following --")
    args = parser.parse_args()
    extra = args.bench_options
    if extra and extra[0] == "--":
        extra = extra[1:]
    args.out.mkdir(parents=True, exist_ok=True)
    exe = str(args.bin.resolve())
    common = ["--data", str(args.data), "--variants", args.variants,
              "--repeats", str(args.repeats), "--latency-note", args.latency_note]
    # --dataset and --query-file given in `extra` must also reach the loader.
    for segments in args.segments:
        static = args.write_every is None
        index_args = []
        if static:
            # Keyed by dataset, root and segment count: another dataset or root must not reuse it.
            dataset = (extra[extra.index("--dataset") + 1] if "--dataset" in extra else "smoke")
            key = re.sub(r"[^A-Za-z0-9._-]+", "_", f"{dataset}-{args.root}-{segments}")
            url_file = args.out / f"index-{key}.url"
            if url_file.exists():
                url = url_file.read_text().strip()
            else:
                loaded = subprocess.run(
                    [exe, "livebench", "--root", args.root, "--data", str(args.data),
                     "--segments", str(segments), "--load-only", *extra],
                    check=True, stdout=subprocess.PIPE, text=True)
                url = loaded.stdout.strip().splitlines()[-1]
                url_file.write_text(url + "\n")
            print("index", url, flush=True)
            index_args = ["--index", url]
        for rate in args.write_every or [0]:
            if args.qps:
                name, options = f"{segments}-qps", ["--qps", args.qps]
            elif args.restart:
                name, options = f"{segments}-restart", ["--restart"]
            elif args.write_every:
                name, options = f"{segments}-write-{rate}", ["--write-every", str(rate)]
            else:
                name, options = f"{segments}-steps", []
            output = args.out / f"{name}.json"
            if output.exists():
                parser.error(f"output already exists: {output}")
            root_args = [] if index_args else ["--root", args.root]
            subprocess.run(
                [exe, "livebench", *root_args, *index_args, *common, "--segments", str(segments),
                 "--out", str(output), *options, *extra],
                check=True,
            )
            print(output, flush=True)


if __name__ == "__main__":
    sys.exit(main())
