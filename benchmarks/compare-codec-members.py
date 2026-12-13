#!/usr/bin/env python3
"""Compare bounded warm decode workloads using exact codec files in fresh PHP processes."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
CODEC_CLASS = "Componenta\\Queue\\Codec\\JsonMessageCodec"
PAIRS = 9
SAMPLES = 3
WARMUP = 100
CHILD_TIMEOUT_SECONDS = 60
PROFILES = {
    "small-plain-3": (256, 3, False, 5000),
    "small-escaped-3": (256, 3, True, 5000),
    "small-plain-32": (256, 32, False, 5000),
    "large-plain-3": (65536, 3, False, 500),
}
PHP_OPTIONS = [
    "-d", "opcache.enable_cli=0",
    "-d", "opcache.jit=off",
    "-d", "opcache.jit_buffer_size=0",
    "-d", "pcov.enabled=0",
    "-d", "xdebug.mode=off",
]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def save_report(output, report):
    temporary = output.with_name(output.name + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(output)


def validate(row, profile, source, source_hash, autoload, autoload_hash, worker, worker_hash):
    body_bytes, header_count, escaped_names, iterations = PROFILES[profile]
    expected_parameters = {
        "body_bytes": body_bytes,
        "header_count": header_count,
        "escaped_member_names": escaped_names,
        "iterations_per_sample": iterations,
        "samples": SAMPLES,
        "warmup": WARMUP,
        "limits": {"body_bytes": 131072, "wire_bytes": 262144, "header_bytes": 8192, "json_depth": 8},
    }
    if row["schema_version"] != 1 or row["profile"] != profile or row["parameters"] != expected_parameters:
        raise RuntimeError("Unexpected worker protocol or profile parameters")
    for field, path, digest in (
        ("source", source, source_hash),
        ("autoload", autoload, autoload_hash),
        ("harness", worker, worker_hash),
    ):
        if row[field] != {"file": str(path), "sha256_before": digest, "sha256_after": digest}:
            raise RuntimeError(f"Incorrect or changing {field} identity")
    if row["loaded_definitions"][CODEC_CLASS] != {"file": str(source), "sha256": source_hash}:
        raise RuntimeError("Selected codec physical-file proof failed")
    if row["file_hashes_before"] != row["file_hashes_after"]:
        raise RuntimeError("A source or fixture runtime file changed during the worker")
    for definition in row["loaded_definitions"].values():
        if row["file_hashes_before"].get(definition["file"]) != definition["sha256"]:
            raise RuntimeError("Loaded-definition hashes disagree")
    fixture = row["fixture"]
    expected_checksum = fixture["expected_public_values_checksum"]
    if fixture["native_json_oracle_verified"] is not True:
        raise RuntimeError("Native fixture oracle was not verified")
    if fixture["escaped_member_count"] != (7 + header_count if escaped_names else 0):
        raise RuntimeError("Incorrect escaped member-name profile")
    if not (body_bytes <= fixture["wire_body_bytes"] < 262144):
        raise RuntimeError("Unexpected bounded fixture size")
    if row["validation"] != {
        "initial_checksum": expected_checksum,
        "after_warmup_checksum": expected_checksum,
        "final_checksum": expected_checksum,
        "public_values_verified": True,
    }:
        raise RuntimeError("Independent public-value oracle failed")
    if len(row["samples"]) != SAMPLES:
        raise RuntimeError("Incomplete batch samples")
    for sample_index, sample in enumerate(row["samples"], 1):
        elapsed = sample["elapsed_ns"]
        value = sample["ns_per_decode"]
        if (
            sample["sample"] != sample_index
            or sample["iterations"] != iterations
            or type(elapsed) is not int
            or elapsed <= 0
            or not math.isfinite(value)
            or value <= 0
            or not math.isclose(value, elapsed / iterations, rel_tol=1e-12)
            or sample["before_checksum"] != expected_checksum
            or sample["after_checksum"] != expected_checksum
            or sample["public_values_verified"] is not True
        ):
            raise RuntimeError("Invalid raw timing or checksum")


def run_worker(execution, command, environment):
    execution.update({"command": command, "started_utc": utc_now(), "status": "running"})
    started = time.monotonic()
    try:
        completed = subprocess.run(
            command, check=False, capture_output=True, text=True, encoding="utf-8",
            timeout=CHILD_TIMEOUT_SECONDS, env=environment,
        )
    except subprocess.TimeoutExpired as error:
        execution.update({
            "status": "timeout",
            "wall_seconds": time.monotonic() - started,
            "stdout": error.stdout.decode("utf-8", errors="replace") if isinstance(error.stdout, bytes) else error.stdout,
            "stderr": error.stderr.decode("utf-8", errors="replace") if isinstance(error.stderr, bytes) else error.stderr,
        })
        raise RuntimeError("PHP worker exceeded the 60-second bound; no retry performed") from error
    execution.update({
        "wall_seconds": time.monotonic() - started,
        "exit_code": completed.returncode, "stdout": completed.stdout, "stderr": completed.stderr,
    })
    if completed.returncode != 0 or completed.stderr.strip():
        execution["status"] = "failed"
        raise RuntimeError("PHP worker failed or emitted diagnostics; preserved raw output, no retry performed")
    row = json.loads(completed.stdout)
    execution["result"] = row
    execution["status"] = "awaiting_validation"
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--php", default="php", help="PHP executable or local wrapper")
    parser.add_argument("--autoload", type=Path, default=Path.cwd() / "vendor/autoload.php")
    parser.add_argument("--baseline", type=Path, default=HERE.parent / "baseline/JsonMessageCodec.php")
    parser.add_argument("--candidate", type=Path, default=HERE.parent / "candidate/JsonMessageCodec.php")
    parser.add_argument("--output", type=Path, default=HERE.parent / "decode-results.json")
    options = parser.parse_args()
    found_php = shutil.which(options.php)
    if found_php is None:
        parser.error("PHP executable was not found")
    php = Path(found_php).resolve(strict=True)
    autoload = options.autoload.resolve(strict=True)
    worker = (HERE / "codec-member-decode.php").resolve(strict=True)
    driver = Path(__file__).resolve(strict=True)
    sources = {"baseline": options.baseline.resolve(strict=True), "candidate": options.candidate.resolve(strict=True)}
    files = {"php_command": php, "autoload": autoload, "worker": worker, "driver": driver, **sources}
    if not all(path.is_file() for path in files.values()):
        parser.error("All selected runtime and source paths must be regular files")
    output = options.output.resolve()
    if output.exists() or output in files.values() or output.with_name(output.name + ".tmp").exists():
        parser.error("Choose a new report path; existing inputs, reports and partial files are not overwritten")
    output.parent.mkdir(parents=True, exist_ok=True)
    hashes_before = {name: sha256(path) for name, path in files.items()}
    environment = dict(os.environ)
    environment["XDEBUG_MODE"] = "off"
    report = {
        "schema_version": 1, "status": "running", "started_utc": utc_now(),
        "protocol": {
            "pairs_per_profile": PAIRS, "samples_per_process": SAMPLES,
            "warmup_per_process": WARMUP, "child_timeout_seconds": CHILD_TIMEOUT_SECONDS,
            "fresh_process_per_variant_profile_pair": True,
            "profile_order": "forward on odd rounds, reversed on even rounds",
            "variant_order": "baseline/candidate on odd rounds, candidate/baseline on even rounds",
            "timing_scope": "warm repeated decode, loop/assignment and replacement-object destruction; setup, first validation, warmup, checksums and final object destruction are outside timers",
            "summary_method": "median of three batch means per process; candidate/baseline process-median ratio per pair; median and full range of nine paired ratios",
            "limits": "local runtime and four bounded valid fixtures only; no hard performance gate, memory, cold-decode, Redis latency or mutation-closure claim",
        },
        "files": {name: str(path) for name, path in files.items()},
        "file_hashes_before": hashes_before,
        "php_options": PHP_OPTIONS, "environment_overrides": {"XDEBUG_MODE": "off"},
        "host": {
            "platform": platform.platform(), "python": sys.version,
            "logical_cpu_count": os.cpu_count(),
            "cpu_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        },
        "rounds": [],
        "profiles": {name: {"pairs": []} for name in PROFILES},
    }
    common_runtime = None
    common_definitions = None
    profile_fixtures = {}
    save_report(output, report)
    try:
        for round_index in range(PAIRS):
            profile_order = list(PROFILES)
            variant_order = ["baseline", "candidate"]
            if round_index % 2:
                profile_order.reverse()
                variant_order.reverse()
            report["rounds"].append({"round": round_index + 1, "profiles": profile_order, "variants": variant_order})
            for profile in profile_order:
                pair = {"round": round_index + 1, "order": variant_order.copy(), "runs": {}}
                report["profiles"][profile]["pairs"].append(pair)
                for variant in variant_order:
                    execution = {}
                    pair["runs"][variant] = execution
                    command = [
                        str(php), *PHP_OPTIONS, str(worker),
                        f"--source={sources[variant]}", f"--autoload={autoload}", f"--profile={profile}",
                    ]
                    print(json.dumps({"event": "start", "round": round_index + 1, "profile": profile, "variant": variant}), flush=True)
                    row = run_worker(execution, command, environment)
                    validate(row, profile, sources[variant], hashes_before[variant], autoload, hashes_before["autoload"], worker, hashes_before["worker"])
                    definitions = {name: entry for name, entry in row["loaded_definitions"].items() if name != CODEC_CLASS}
                    if common_runtime is None:
                        common_runtime, common_definitions = row["runtime"], definitions
                    elif row["runtime"] != common_runtime or definitions != common_definitions:
                        raise RuntimeError("Runtime or real shared queue definitions differ across worker processes")
                    if profile not in profile_fixtures:
                        profile_fixtures[profile] = row["fixture"]
                    elif row["fixture"] != profile_fixtures[profile]:
                        raise RuntimeError("Input bytes or independently expected values differ within a profile")
                    execution["status"] = "accepted"
                    save_report(output, report)
                process_medians = {
                    variant: statistics.median(sample["ns_per_decode"] for sample in pair["runs"][variant]["result"]["samples"])
                    for variant in ("baseline", "candidate")
                }
                pair["process_median_ns_per_decode"] = process_medians
                pair["candidate_over_baseline"] = process_medians["candidate"] / process_medians["baseline"]
                save_report(output, report)
                print(json.dumps({"event": "pair", "round": round_index + 1, "profile": profile, "candidate_over_baseline": pair["candidate_over_baseline"]}), flush=True)
        for field in ("body_sha256", "application_headers_sha256", "mapped_headers_sha256", "expected_public_values_checksum"):
            if profile_fixtures["small-plain-3"][field] != profile_fixtures["small-escaped-3"][field]:
                raise RuntimeError("Plain and escaped profiles no longer express identical public values")
        for name, profile in report["profiles"].items():
            pairs = profile["pairs"]
            if len(pairs) != PAIRS:
                raise RuntimeError("Incomplete independent process pairs")
            ratios = [pair["candidate_over_baseline"] for pair in pairs]
            profile["summary"] = {
                "median_paired_candidate_over_baseline": statistics.median(ratios),
                "paired_ratio_range": [min(ratios), max(ratios)],
                "baseline_median_of_process_medians_ns_per_decode": statistics.median(pair["process_median_ns_per_decode"]["baseline"] for pair in pairs),
                "candidate_median_of_process_medians_ns_per_decode": statistics.median(pair["process_median_ns_per_decode"]["candidate"] for pair in pairs),
            }
        hashes_after = {name: sha256(path) for name, path in files.items()}
        report["file_hashes_after"] = hashes_after
        if hashes_after != hashes_before:
            raise RuntimeError("Selected runtime, source or harness file changed across the comparison")
        report.update({"status": "complete", "completed_utc": utc_now(), "actual_runtime": common_runtime})
        save_report(output, report)
    except (Exception, KeyboardInterrupt) as error:
        report.update({
            "status": "failed", "finished_utc": utc_now(),
            "failure": {"type": type(error).__name__, "message": str(error)},
            "file_hashes_after": {name: sha256(path) for name, path in files.items() if path.is_file()},
        })
        save_report(output, report)
        raise
    for name, profile in report["profiles"].items():
        print(json.dumps({"profile": name, **profile["summary"]}), flush=True)
    print(json.dumps({"status": "complete", "report": str(output), "report_sha256": sha256(output)}), flush=True)


if __name__ == "__main__":
    main()
