#!/usr/bin/env python3
"""Compare exact pre-migration and current Queue sources on one disposable Redis."""
import json
import math
import pathlib
import statistics
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
BASELINE = ROOT / ".integration-queue-baseline" / "src"
CURRENT = ROOT / "src"
ROUNDS = 5
SAMPLES = 300


def percentile(values, percentile_value):
    return sorted(values)[math.ceil(len(values) * percentile_value) - 1] / 1e6


def run(variant, size):
    source = BASELINE if variant == "baseline" else CURRENT
    result = subprocess.run(
        [
            "php",
            str(ROOT / "benchmarks" / "redis-migration-roundtrip.php"),
            variant,
            str(source),
            str(size),
            str(SAMPLES),
        ],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=True,
        timeout=120,
    )
    row = json.loads(result.stdout)
    if row["variant"] != variant or row["bytes"] != size:
        raise RuntimeError("Unexpected benchmark identity")
    for field in ("latencies_ns", "publish_ns", "consume_ns"):
        if len(row[field]) != SAMPLES or any(x <= 0 for x in row[field]):
            raise RuntimeError("Incomplete benchmark sample set")
    return row


def summary(rows, field):
    return {
        label: round(statistics.median(percentile(row[field], fraction) for row in rows), 4)
        for label, fraction in (("p50_ms", 0.5), ("p95_ms", 0.95), ("p99_ms", 0.99))
    }


def main():
    report = {
        "rounds": ROUNDS,
        "samples_per_variant_per_round": SAMPLES,
        "profiles": [],
    }
    for size in (256, 65536):
        runs = {"baseline": [], "shared": []}
        ratios = []
        for index in range(ROUNDS):
            order = ("baseline", "shared") if index % 2 == 0 else ("shared", "baseline")
            pair = {}
            for variant in order:
                row = run(variant, size)
                runs[variant].append(row)
                pair[variant] = row
            ratios.append(
                statistics.mean(pair["shared"]["latencies_ns"])
                / statistics.mean(pair["baseline"]["latencies_ns"])
            )
        report["profiles"].append({
            "payload_bytes": size,
            "measured_roundtrips_per_variant": ROUNDS * SAMPLES,
            "baseline": {
                field: summary(runs["baseline"], field)
                for field in ("latencies_ns", "publish_ns", "consume_ns")
            },
            "shared": {
                field: summary(runs["shared"], field)
                for field in ("latencies_ns", "publish_ns", "consume_ns")
            },
            "median_paired_mean_latency_ratio": round(statistics.median(ratios), 4),
            "paired_mean_latency_ratios": [round(x, 4) for x in ratios],
        })
    print(json.dumps(report, indent=2))
    if len(sys.argv) > 1:
        pathlib.Path(sys.argv[1]).write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
