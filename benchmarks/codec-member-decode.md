# Member-name decoding benchmark

This comparison measures warm `JsonMessageCodec::decode()` calls before and
after avoiding separate JSON decoding of member names without escapes. The
complete envelope has already passed `json_validate`; escaped names continue
through the existing native decoder. Public values and admission rules are
unchanged.

## Reproduce

Use the existing project Composer runtime. Export the exact baseline codec,
then provide explicit paths to the comparison driver:

```bash
git show 8d3e47107d9eb47199419914ed79d1c7cf51edc8:src/Codec/JsonMessageCodec.php > /tmp/queue-codec-before.php
python3 benchmarks/compare-codec-members.py \
  --php php \
  --autoload "$PWD/vendor/autoload.php" \
  --baseline /tmp/queue-codec-before.php \
  --candidate "$PWD/src/Codec/JsonMessageCodec.php" \
  --output /tmp/queue-codec-decode.json
```

Choose a new output path for each run. Existing reports are not overwritten.
The scripts install no dependencies and make no Redis or network requests.
The selected autoload file is a trusted existing project runtime. Both codec
source files are selected explicitly; a missing or incorrect declaration
causes failure rather than fallback to another Composer-loaded codec.

The measured baseline SHA256 is
`5e8dacde3c8e3c08a864d7d516b0a0c89f2a4b3e99b2705825357eaab82009b0`;
the candidate SHA256 is
`e2a40087990897998b3d0878b9e6f39b3bd2852ee93ae4d2c0af1e54f54352f1`.
The baseline source also matches the preceding `c363bf32` revision.

## Workloads and method

| Profile | Decoded body | Application headers | Member names | Iterations per batch |
| --- | ---: | ---: | --- | ---: |
| `small-plain-3` | 256 bytes | 3 | Plain | 5,000 |
| `small-escaped-3` | 256 bytes | 3 | Escaped first character of every root/header name | 5,000 |
| `small-plain-32` | 256 bytes | 32 | Plain | 5,000 |
| `large-plain-3` | 65,536 bytes | 3 | Plain | 500 |

Fixtures are ordinary valid envelopes within the configured limits. A native
JSON encoder creates their wire bytes outside timing; independently specified
ID, type, schema version, complete binary body and header values define the
decode oracle. The plain and escaped three-header profiles have identical
public values. Header values include UTF-8, quotes and a backslash. Production
encode is not used to construct the expected result.

Each profile has nine adjacent baseline/candidate pairs in fresh PHP processes.
Variant order alternates, giving five baseline-first and four candidate-first
pairs. Profile order reverses on every second round. A run contains 72 processes,
each with 100 warmup decodes and three timed batches using one real codec.

Timers include repeated decode, loop/assignment and destruction of the previous
result on replacement. Definition loading, input preparation, first decode,
warmup, strict value/checksum checks and final result destruction are outside.
Full public values are verified before and after each batch, not on every
timed iteration. No owned-module mocks or private call counters are used.

The worker checks physical class paths and source hashes. Shared Queue
definitions and runtime metadata must match across processes. OPcache CLI,
JIT, PCOV and Xdebug are explicitly disabled and their actual settings recorded.
Each child has a 60-second bound; any failure stops the comparison without
automatic retry. Raw output and partial results are preserved.

## Observed results

The final publishable harness was measured on PHP 8.5.13 CLI, 64-bit. Each
process first contributes the median of its three batch means. The ratio
for a pair is candidate divided by baseline; the reported result is the
median of those nine ratios. It is not the ratio of separate timing medians,
a per-message latency percentile or a confidence interval.

| Profile | Median paired ratio | Range of nine paired ratios | Candidate faster |
| --- | ---: | ---: | ---: |
| Small plain, 3 headers | 0.92982 | 0.88331–1.01470 | 6/9 pairs |
| Small escaped, 3 headers | 0.98792 | 0.85875–1.06071 | 6/9 pairs |
| Small plain, 32 headers | 0.88468 | 0.79686–0.97799 | 9/9 pairs |
| Large plain, 3 headers | 0.96901 | 0.73744–1.20437 | 5/9 pairs |

The first complete comparison used the same protocol and candidate. Its
median ratios were 0.91939, 0.99226, 0.90786 and 1.00157 respectively. The
repository style gate then required expanding the benchmark closure's `use`
list onto separate lines. No timer, input, oracle, protocol or candidate code
changed. The comparison was repeated on the exact publishable files; both
complete series are retained in the
[results](../docs/evidence/codec-member-decode-comparison-2026-12-13.json).

The two runs support a local improvement for small messages with plain member
names, strongest with 32 headers where all pairs improved in both runs. The
escaped-name and large-body profiles vary around baseline; no stable improvement
is claimed for them. Scheduling, CPU scaling and temperature were uncontrolled.
There is no speed threshold, memory measurement, cold-start or Redis/network
latency claim. Existing correctness suites are separate from this benchmark.
The two open preallocation-guard mutation records remain open.

The results file contains every batch timing and pair from both runs, common
runtime/input metadata, checksums and hashes identifying the complete decoded
reports. Repeated raw stdout and absolute-path file maps are omitted from this
projection. The final full-report SHA256 is
`628c4ea7583f25ae1a7dd73cfe2bfb7bb3ff4daf74c58714cf68c8ef18a06e66`.
