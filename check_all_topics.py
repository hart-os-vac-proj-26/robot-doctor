#!/usr/bin/env python3
"""Detect cross-topic errors/anomalies in a bag time window."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

from rosbags.highlevel import AnyReader, AnyReaderError
from rosbags.typesys import Stores, get_typestore

from build_baseline import classify_topic, validate_bag_path

DEFAULT_OUTPUT_PATH = Path("all_topics_anomaly_report.json")
DEFAULT_PROGRESS_INTERVAL = 100_000
DEFAULT_MIN_TOPIC_SECONDS = 10
DEFAULT_RATE_Z = 3.5
IGNORED_DECODE_ERROR_PATTERNS = (
    "'D' is an invalid field name",
    "invalid field name",
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Scan all topics in a [start, end] window and report decode errors, "
            "warnings/faults, and topic-rate anomalies."
        )
    )
    parser.add_argument(
        "bag_path",
        type=Path,
        help="Path to a .mcap/.db3 bag file (or ROS 2 bag directory).",
    )
    parser.add_argument("--start", type=float, required=True, help="Window start (seconds from bag start).")
    parser.add_argument("--end", type=float, required=True, help="Window end (seconds from bag start).")
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help=(
            "Optional baseline_profile.json from build_baseline.py. "
            "When provided, per-topic rate anomalies are compared against baseline window_avg_hz."
        ),
    )
    parser.add_argument(
        "--include-big-data-rate-anomalies",
        action="store_true",
        help="Include rate anomalies for topics classified as big_data (default: disabled).",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help=f"Output report JSON path (default: {DEFAULT_OUTPUT_PATH}).",
    )
    parser.add_argument(
        "--progress-interval",
        type=int,
        default=DEFAULT_PROGRESS_INTERVAL,
        help=f"Progress print interval by message count (default: {DEFAULT_PROGRESS_INTERVAL}).",
    )
    parser.add_argument(
        "--min-topic-seconds",
        type=int,
        default=DEFAULT_MIN_TOPIC_SECONDS,
        help=f"Min active seconds for rate anomaly checks (default: {DEFAULT_MIN_TOPIC_SECONDS}).",
    )
    parser.add_argument(
        "--rate-z-threshold",
        type=float,
        default=DEFAULT_RATE_Z,
        help=f"Rate anomaly threshold (default: {DEFAULT_RATE_Z}).",
    )
    return parser.parse_args(argv)


def validate_options(args: argparse.Namespace) -> None:
    if not math.isfinite(args.start) or args.start < 0:
        raise ValueError(f"--start must be finite and >= 0, got {args.start}")
    if not math.isfinite(args.end):
        raise ValueError(f"--end must be finite, got {args.end}")
    if args.end <= args.start:
        raise ValueError(f"--end ({args.end}) must be greater than --start ({args.start})")
    if args.progress_interval < 1:
        raise ValueError(f"--progress-interval must be >= 1, got {args.progress_interval}")
    if args.min_topic_seconds < 2:
        raise ValueError(f"--min-topic-seconds must be >= 2, got {args.min_topic_seconds}")
    if not math.isfinite(args.rate_z_threshold) or args.rate_z_threshold <= 0:
        raise ValueError(f"--rate-z-threshold must be finite and > 0, got {args.rate_z_threshold}")


def robust_stats(values: list[float]) -> tuple[float, float]:
    med = statistics.median(values)
    deviations = [abs(v - med) for v in values]
    mad = statistics.median(deviations)
    return med, mad


def is_ignored_decode_error(msg_type: str, error: str | None) -> bool:
    if error is None:
        return False
    if msg_type != "sensor_msgs/msg/CameraInfo":
        return False
    return any(pattern in error for pattern in IGNORED_DECODE_ERROR_PATTERNS)


def load_baseline_profile(path: Path | None) -> tuple[dict[str, str], dict[str, float]]:
    if path is None:
        return {}, {}
    if not path.exists():
        raise FileNotFoundError(f"Baseline file does not exist: {path}")

    data = json.loads(path.read_text(encoding="utf-8"))
    topic_class: dict[str, str] = {}
    topic_rate: dict[str, float] = {}

    for row in data.get("topic_inventory", []):
        topic = row.get("topic")
        klass = row.get("class")
        if isinstance(topic, str) and isinstance(klass, str):
            topic_class[topic] = klass

    for row in data.get("window_baseline", {}).get("topics", []):
        topic = row.get("topic")
        rate = row.get("window_avg_hz")
        if isinstance(topic, str) and isinstance(rate, (int, float)):
            topic_rate[topic] = float(rate)

    return topic_class, topic_rate


def compute_window_bounds(
    bag_start_ns: int,
    bag_end_ns_exclusive: int,
    start_s: float,
    end_s: float,
) -> tuple[float, int, int]:
    bag_duration_s = max(0.0, (bag_end_ns_exclusive - bag_start_ns) / 1e9)
    if start_s > bag_duration_s:
        raise ValueError(f"--start ({start_s}) is beyond bag duration ({bag_duration_s:.3f}s).")
    effective_end_s = min(end_s, bag_duration_s)

    start_ns = bag_start_ns + int(start_s * 1e9)
    end_ns = bag_start_ns + int(effective_end_s * 1e9)
    if start_ns >= end_ns:
        raise ValueError("Selected window is empty after clamping to bag time range.")
    return effective_end_s, start_ns, end_ns


def analyze_all_topics(
    bag_path: Path,
    start_s: float,
    end_s: float,
    baseline_path: Path | None,
    include_big_data_rate_anomalies: bool,
    progress_interval: int,
    min_topic_seconds: int,
    rate_z_threshold: float,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    validated_path = validate_bag_path(bag_path)
    typestore = get_typestore(Stores.LATEST)
    baseline_class, baseline_rate = load_baseline_profile(baseline_path)

    topic_counts: dict[str, int] = defaultdict(int)
    topic_decode_errors: dict[str, int] = defaultdict(int)
    topic_first_decode_error: dict[str, str] = {}
    topic_ignored_decode_errors: dict[str, int] = defaultdict(int)
    per_second_counts: dict[str, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    topic_msgtype: dict[str, str] = {}
    topic_class: dict[str, str] = {}

    rosout_warnings: list[dict[str, Any]] = []
    diagnostic_warnings: list[dict[str, Any]] = []
    decode_error_samples: list[dict[str, Any]] = []

    processed_messages = 0
    decoded_messages = 0

    with AnyReader([validated_path], default_typestore=typestore) as reader:
        effective_end_s, start_ns, end_ns = compute_window_bounds(
            reader.start_time,
            reader.end_time,
            start_s,
            end_s,
        )
        bag_duration_s = max(0.0, (reader.end_time - reader.start_time) / 1e9)

        for topic_name, topic_info in reader.topics.items():
            msgtype = topic_info.msgtype or "<unknown>"
            topic_msgtype[topic_name] = msgtype
            topic_avg_hz = (topic_info.msgcount / bag_duration_s) if bag_duration_s > 0 else 0.0
            topic_class[topic_name] = baseline_class.get(
                topic_name,
                classify_topic(topic_name, msgtype, topic_avg_hz),
            )

        for conn, timestamp_ns, rawdata in reader.messages(
            connections=reader.connections,
            start=start_ns,
            stop=end_ns,
        ):
            processed_messages += 1
            topic = conn.topic
            topic_counts[topic] += 1
            topic_msgtype.setdefault(topic, conn.msgtype)
            topic_class.setdefault(topic, baseline_class.get(topic, classify_topic(topic, conn.msgtype, 0.0)))

            rel_s = (timestamp_ns - reader.start_time) / 1e9
            sec = int(rel_s)
            per_second_counts[topic][sec] += 1

            decode_error: str | None = None
            decoded = None
            try:
                decoded = reader.deserialize(rawdata, conn.msgtype)
                decoded_messages += 1
            except Exception as err:  # noqa: BLE001
                decode_error = str(err)

            if decode_error is not None:
                if is_ignored_decode_error(conn.msgtype, decode_error):
                    topic_ignored_decode_errors[topic] += 1
                else:
                    topic_decode_errors[topic] += 1
                    if topic not in topic_first_decode_error:
                        topic_first_decode_error[topic] = decode_error
                    if len(decode_error_samples) < 20:
                        decode_error_samples.append(
                            {
                                "second": sec,
                                "topic": topic,
                                "msg_type": conn.msgtype,
                                "error": decode_error,
                            }
                        )

            if decoded is not None and conn.msgtype == "rcl_interfaces/msg/Log":
                level = int(getattr(decoded, "level", 0))
                if level >= 30 and len(rosout_warnings) < 200:
                    rosout_warnings.append(
                        {
                            "second": sec,
                            "level": level,
                            "name": getattr(decoded, "name", ""),
                            "msg": getattr(decoded, "msg", ""),
                        }
                    )

            if decoded is not None and conn.msgtype == "diagnostic_msgs/msg/DiagnosticArray":
                statuses = getattr(decoded, "status", [])
                for status in statuses:
                    level = int(getattr(status, "level", 0))
                    if level > 0 and len(diagnostic_warnings) < 200:
                        diagnostic_warnings.append(
                            {
                                "second": sec,
                                "level": level,
                                "name": getattr(status, "name", ""),
                                "message": getattr(status, "message", ""),
                                "hardware_id": getattr(status, "hardware_id", ""),
                            }
                        )

            if processed_messages % progress_interval == 0:
                print(
                    f"Processed {processed_messages:,} msgs in window (t={rel_s:.1f}s)...",
                    flush=True,
                )

    rate_anomalies: list[dict[str, Any]] = []
    for topic, sec_map in per_second_counts.items():
        if len(sec_map) < min_topic_seconds:
            continue
        klass = topic_class.get(topic, "slow_drifting")
        if klass == "big_data" and not include_big_data_rate_anomalies:
            continue

        seconds = sorted(sec_map)
        counts = [float(sec_map[s]) for s in seconds]
        base_hz = baseline_rate.get(topic)

        if base_hz is not None and base_hz > 0:
            expected = base_hz
            denom = math.sqrt(expected)
            if denom <= 0:
                continue
            for sec, count in zip(seconds, counts, strict=True):
                z = (count - expected) / denom
                if abs(z) >= rate_z_threshold:
                    rate_anomalies.append(
                        {
                            "topic": topic,
                            "class": klass,
                            "second": sec,
                            "count": int(count),
                            "expected_count": expected,
                            "z_score": round(z, 4),
                            "kind": "rate_spike" if z > 0 else "rate_drop",
                            "method": "baseline_z",
                        }
                    )
            continue

        med, mad = robust_stats(counts)
        if mad <= 0:
            continue
        for sec, count in zip(seconds, counts, strict=True):
            rz = 0.6745 * (count - med) / mad
            if abs(rz) >= rate_z_threshold:
                rate_anomalies.append(
                    {
                        "topic": topic,
                        "class": klass,
                        "second": sec,
                        "count": int(count),
                        "median_count": med,
                        "mad": mad,
                        "robust_z": round(rz, 4),
                        "kind": "rate_spike" if rz > 0 else "rate_drop",
                        "method": "robust_z",
                    }
                )

    rate_anomalies.sort(
        key=lambda x: abs(x.get("z_score", x.get("robust_z", 0.0))),
        reverse=True,
    )

    topic_stats = []
    for topic, count in sorted(topic_counts.items(), key=lambda x: x[1], reverse=True):
        decode_err_count = topic_decode_errors.get(topic, 0)
        row = {
            "topic": topic,
            "class": topic_class.get(topic, "unknown"),
            "message_type": topic_msgtype.get(topic, "<unknown>"),
            "message_count": count,
            "baseline_window_avg_hz": baseline_rate.get(topic),
            "decode_error_count": decode_err_count,
            "ignored_decode_error_count": topic_ignored_decode_errors.get(topic, 0),
            "decode_error_ratio": round(decode_err_count / count, 6),
            "first_decode_error": topic_first_decode_error.get(topic),
        }
        topic_stats.append(row)

    issues: list[dict[str, Any]] = []
    for row in topic_stats:
        if row["decode_error_count"] > 0:
            issues.append(
                {
                    "severity": "high" if row["decode_error_ratio"] > 0.2 else "medium",
                    "type": "decode_error",
                    "topic": row["topic"],
                    "class": row["class"],
                    "detail": (
                        f"{row['decode_error_count']} decode errors out of "
                        f"{row['message_count']} messages."
                    ),
                }
            )

    for entry in rosout_warnings[:50]:
        sev = "high" if entry["level"] >= 40 else "medium"
        issues.append(
            {
                "severity": sev,
                "type": "rosout_warning",
                "topic": "/rosout",
                "second": entry["second"],
                "detail": f"{entry['name']}: {entry['msg']}",
            }
        )

    for entry in diagnostic_warnings[:50]:
        sev = "high" if entry["level"] >= 2 else "medium"
        issues.append(
            {
                "severity": sev,
                "type": "diagnostic_status",
                "second": entry["second"],
                "detail": f"{entry['name']}: {entry['message']}",
            }
        )

    for entry in rate_anomalies[:100]:
        issues.append(
            {
                "severity": "medium",
                "type": entry["kind"],
                "topic": entry["topic"],
                "class": entry["class"],
                "second": entry["second"],
                "detail": (
                    f"count={entry['count']} "
                    f"{'z' if 'z_score' in entry else 'robust_z'}="
                    f"{entry.get('z_score', entry.get('robust_z'))}"
                ),
            }
        )

    severity_rank = {"high": 2, "medium": 1, "low": 0}
    issues.sort(key=lambda x: severity_rank.get(x["severity"], 0), reverse=True)

    high_count = sum(1 for x in issues if x["severity"] == "high")
    medium_count = sum(1 for x in issues if x["severity"] == "medium")
    if high_count > 0:
        summary = f"Found {high_count} high-severity and {medium_count} medium-severity issue(s)."
    elif medium_count > 0:
        summary = f"No high-severity issues. Found {medium_count} medium-severity issue(s)."
    else:
        summary = "No notable decode, warning/fault, or rate anomalies were detected in this window."

    return {
        "bag_path": str(validated_path),
        "window_seconds": {"start": start_s, "end": effective_end_s},
        "baseline_path": str(baseline_path) if baseline_path is not None else None,
        "message_count": processed_messages,
        "decoded_message_count": decoded_messages,
        "topic_count": len(topic_counts),
        "summary": summary,
        "issue_counts": {
            "high": high_count,
            "medium": medium_count,
            "total": len(issues),
        },
        "issues": issues[:300],
        "topic_stats": topic_stats[:500],
        "decode_error_samples": decode_error_samples,
        "ignored_decode_error_total": sum(topic_ignored_decode_errors.values()),
        "rosout_warnings": rosout_warnings[:200],
        "diagnostic_warnings": diagnostic_warnings[:200],
        "rate_anomalies": rate_anomalies[:300],
        "elapsed_seconds": round(time.perf_counter() - t0, 3),
    }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate_options(args)
        report = analyze_all_topics(
            bag_path=args.bag_path,
            start_s=args.start,
            end_s=args.end,
            baseline_path=args.baseline,
            include_big_data_rate_anomalies=args.include_big_data_rate_anomalies,
            progress_interval=args.progress_interval,
            min_topic_seconds=args.min_topic_seconds,
            rate_z_threshold=args.rate_z_threshold,
        )
    except (FileNotFoundError, ValueError, AnyReaderError, OSError) as err:
        print(f"Error: {err}", file=sys.stderr)
        return 1

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(
        f"Saved all-topic anomaly report ({report['issue_counts']['total']} issues, "
        f"{report['issue_counts']['high']} high severity) to {args.output}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
