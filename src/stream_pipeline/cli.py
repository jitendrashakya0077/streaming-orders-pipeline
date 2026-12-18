"""Command line entry points: generate the demo data, run the job, inspect output."""

import argparse
import hashlib
import json
import os
import sys

from pyspark.sql import functions as F

from .config import JobConfig
from .generator import build_arrivals, write_arrivals


def _spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName("streaming-orders-pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def cmd_generate(args):
    arrivals = build_arrivals(seed=args.seed, files=args.files, per_file=args.per_file)
    paths = write_arrivals(arrivals, args.out_dir)
    total = sum(len(batch) for batch in arrivals)
    print(f"wrote {len(paths)} arrival files, {total} events, to {args.out_dir}")
    for path, batch in zip(paths, arrivals):
        print(f"  {os.path.basename(path)}: {len(batch)} events")


def cmd_run(args):
    from .job import replay_arrivals, run_job

    cfg = JobConfig(
        input_path=args.input,
        output_root=args.output,
        window=args.window,
        allowed_lateness=args.allowed_lateness,
        max_files_per_trigger=args.max_files_per_trigger,
        trigger_mode=args.trigger_mode,
        processing_time=args.processing_time,
    )
    spark = _spark()
    try:
        if args.replay:
            paths = replay_arrivals(spark, cfg, args.arrivals or args.input, pattern=args.pattern)
            print(f"replayed {len(paths)} arrival files one batch at a time")
        else:
            run_job(spark, cfg)
    finally:
        spark.stop()
    print(f"done: windows in {cfg.windows_path}, totals in {cfg.running_path}")


def cmd_verify(args):
    spark = _spark()
    try:
        windows = (
            spark.read.parquet(os.path.join(args.output, "windows"))
            .select(
                F.date_format("window_start", "HH:mm").alias("window_start"),
                F.date_format("window_end", "HH:mm").alias("window_end"),
                "region",
                "orders",
                "gross",
            )
            .orderBy("window_start", "region")
        )
        rows = windows.collect()
        print(f"window rows: {len(rows)}")
        print(f"{'window_start':<14}{'window_end':<12}{'region':<8}{'orders':>7}{'gross':>10}")
        for row in rows:
            print(
                f"{row['window_start']:<14}{row['window_end']:<12}"
                f"{row['region']:<8}{row['orders']:>7}{row['gross']:>10.2f}"
            )
        digest = hashlib.sha256(
            "\n".join(
                sorted(
                    f"{r['window_start']}|{r['window_end']}|{r['region']}|{r['orders']}|{r['gross']}"
                    for r in rows
                )
            ).encode()
        ).hexdigest()
        print(f"content checksum: {digest[:16]}")
        print(f"total orders: {sum(r['orders'] for r in rows)}")
        print(f"total gross:  {round(sum(r['gross'] for r in rows), 2)}")

        totals_path = os.path.join(args.output, "running_totals.json")
        if os.path.exists(totals_path):
            with open(totals_path, encoding="utf-8") as handle:
                print("running totals:", json.dumps(json.load(handle), sort_keys=True))
        dead = os.path.join(args.output, "dead_letter")
        if os.path.isdir(dead):
            print("dead letter rows:", spark.read.json(dead).count())
    finally:
        spark.stop()


def build_parser():
    parser = argparse.ArgumentParser(prog="stream_pipeline")
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="write seeded synthetic arrival files")
    gen.add_argument("--out-dir", default="data/landing")
    gen.add_argument("--seed", type=int, default=7)
    gen.add_argument("--files", type=int, default=5)
    gen.add_argument("--per-file", type=int, default=8)
    gen.set_defaults(func=cmd_generate)

    run = sub.add_parser("run", help="run the streaming job")
    run.add_argument("--input", default="data/staging", help="directory the job reads as its landing zone")
    run.add_argument("--arrivals", default="data/arrivals", help="arrival files to replay, one batch each")
    run.add_argument("--output", default="data/warehouse")
    run.add_argument("--window", default="5 minutes")
    run.add_argument("--allowed-lateness", default="10 minutes")
    run.add_argument("--max-files-per-trigger", type=int, default=1)
    run.add_argument("--trigger-mode", default="available_now", choices=["available_now", "processing_time"])
    run.add_argument("--processing-time", default="30 seconds")
    run.add_argument("--replay", action="store_true", help="feed arrival files one batch at a time, in name order")
    run.add_argument("--pattern", default="arrival_*.jsonl")
    run.set_defaults(func=cmd_run)

    ver = sub.add_parser("verify", help="print the published windows")
    ver.add_argument("--output", default="data/warehouse")
    ver.set_defaults(func=cmd_verify)
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    args.func(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
