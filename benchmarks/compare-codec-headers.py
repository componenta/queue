#!/usr/bin/env python3
"""Compare exact codec source files in alternating, independent PHP processes."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import subprocess


ROOT = Path(__file__).resolve().parents[1]


def positive_integer(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Value must be a positive integer")
    return number


def run(options, source, source_hash, scenario, size, iterations):
    completed = subprocess.run(
        [
            options.php,
            str(ROOT / "benchmarks" / "codec-headers.php"),
            f"--source={source}",
            f"--scenario={scenario}",
            f"--bytes={size}",
            f"--iterations={iterations}",
            f"--samples={options.samples}",
            f"--warmup={options.warmup}",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    if completed.stderr.strip():
        raise RuntimeError(completed.stderr)
    row = json.loads(completed.stdout)
    if (
        row["source"] != str(source)
        or row["source_sha256"] != source_hash
        or row["scenario"] != scenario
        or row["payload_bytes"] != size
        or row["iterations"] != iterations
        or row["warmup"] != options.warmup
        or row["shared_value_initialized_before_timing"] is not True
        or len(row["samples_ns"]) != options.samples
        or any(not math.isfinite(value) or value <= 0 for value in row["samples_ns"])
        or row["checksum"] != options.samples * iterations * row["wire_body_bytes"]
    ):
        raise RuntimeError("Incomplete or unexpected codec benchmark result")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--php", default="php", help="PHP executable or wrapper")
    parser.add_argument("--baseline", required=True, type=Path, help="Baseline JsonMessageCodec.php")
    parser.add_argument("--candidate", type=Path, default=ROOT / "src" / "Codec" / "JsonMessageCodec.php")
    parser.add_argument("--output", required=True, type=Path, help="JSON report with all raw samples")
    parser.add_argument("--pairs", type=positive_integer, default=5)
    parser.add_argument("--samples", type=positive_integer, default=5)
    parser.add_argument("--warmup", type=positive_integer, default=1000)
    options = parser.parse_args()
    sources = {"baseline": options.baseline.resolve(strict=True), "candidate": options.candidate.resolve(strict=True)}
    if not all(source.is_file() for source in sources.values()):
        parser.error("Both source paths must name PHP files")
    source_hashes = {variant: hashlib.sha256(source.read_bytes()).hexdigest() for variant, source in sources.items()}
    profiles = [
        ("reused_codec", 256, 20_000),
        ("reused_codec", 65_536, 3000),
        ("fresh_codec_after_warmup", 256, 20_000),
    ]
    report = {
        "pairs": options.pairs,
        "samples_per_process": options.samples,
        "warmup": options.warmup,
        "php_command": options.php,
        "source_hashes": source_hashes,
        "timing_scope": "Encoding only, after shared-value initialization; no cold-process or Redis latency claim",
        "profiles": [],
    }
    for scenario, size, iterations in profiles:
        pairs = []
        for index in range(options.pairs):
            order = ["baseline", "candidate"] if index % 2 == 0 else ["candidate", "baseline"]
            pair = {"order": order}
            for variant in order:
                pair[variant] = run(options, sources[variant], source_hashes[variant], scenario, size, iterations)
            for field in ("oracle_sha256", "wire_body_bytes", "php", "php_int_size", "opcache_cli", "jit"):
                if pair["baseline"][field] != pair["candidate"][field]:
                    raise RuntimeError(f"Different oracle or runtime for paired field {field}")
            pair["ratio"] = statistics.median(pair["candidate"]["samples_ns"]) / statistics.median(pair["baseline"]["samples_ns"])
            pairs.append(pair)
        ratios = [pair["ratio"] for pair in pairs]
        profile = {
            "scenario": scenario,
            "payload_bytes": size,
            "iterations_per_sample": iterations,
            "pairs": pairs,
            "median_paired_ratio": statistics.median(ratios),
            "paired_range": [min(ratios), max(ratios)],
            "baseline_median_ns": statistics.median(statistics.median(pair["baseline"]["samples_ns"]) for pair in pairs),
            "candidate_median_ns": statistics.median(statistics.median(pair["candidate"]["samples_ns"]) for pair in pairs),
        }
        report["profiles"].append(profile)
        print(json.dumps({key: value for key, value in profile.items() if key != "pairs"}), flush=True)
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
