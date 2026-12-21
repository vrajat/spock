#!/usr/bin/env python3
"""Run paired cache benchmarks against an existing object-store endpoint."""
import argparse
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=Path("target/debug/spock-bench"))
    parser.add_argument("--root", required=True, help="Dedicated benchmark bucket or prefix")
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="New directory for raw JSON")
    parser.add_argument("--segments", type=int, nargs="+", default=[1, 4, 8])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write-every", type=int, nargs="+")
    mode.add_argument("--qps", help="Comma-separated offered rates")
    parser.add_argument("bench_options", nargs=argparse.REMAINDER,
                        help="Extra livebench options following --")
    args = parser.parse_args()
    extra = args.bench_options
    if extra and extra[0] == "--":
        extra = extra[1:]
    args.out.mkdir(parents=True, exist_ok=True)
    command = [str(args.bin.resolve()), "livebench", "--root", args.root, "--data", str(args.data)]
    for segments in args.segments:
        for rate in args.write_every or [0]:
            name = f"{segments}-qps" if args.qps else f"{segments}-write-{rate}"
            output = args.out / f"{name}.json"
            if output.exists():
                parser.error(f"output already exists: {output}")
            options = ["--qps", args.qps] if args.qps else ["--write-every", str(rate)]
            subprocess.run(
                [*command, "--segments", str(segments), "--out", str(output), *options, *extra],
                check=True,
            )
            print(output, flush=True)


if __name__ == "__main__":
    main()
