#!/usr/bin/env python3
"""Build an all-topic baseline profile from a ROS 2 bag non-failure window.

Outputs:
1) Full bag topic inventory (topic, type, count, avg rate, class).
2) Window baseline signals per topic for failure triage:
   - rate and inter-arrival timing stats
   - payload-size stats
   - sampled numeric-field stats for numeric topics
   - sampled status-value frequencies for status/text topics
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter
from dataclasses import dataclass, field, fields, is_dataclass
from pathlib import Path
from typing import Any

from rosbags.highlevel import AnyReader, AnyReaderError
from rosbags.typesys import Stores, get_typestore

SUPPORTED_EXTENSIONS = {".mcap", ".db3"}
DEFAULT_OUTPUT_PATH = Path("baseline_profile.json")

BIG_DATA_TYPES = {
    "sensor_msgs/msg/Image",
    "sensor_msgs/msg/CompressedImage",
    "sensor_msgs/msg/PointCloud2",
    "sensor_msgs/msg/CameraInfo",
    "rasg_nav_msgs/msg/DensePointCloud2",
    "nav_msgs/msg/OccupancyGrid",
}

STATUS_TYPES = {
    "diagnostic_msgs/msg/DiagnosticArray",
    "rosgraph_msgs/msg/Log",
    "rcl_interfaces/msg/Log",
    "std_msgs/msg/String",
    "std_msgs/msg/Bool",
    "actionlib_msgs/msg/GoalStatusArray",
}

BIG_DATA_KEYWORDS = (
    "image",
    "camera",
    "pointcloud",
    "velodyne_points",
    "occupancy",
    "terrain_grid",
)

STATUS_KEYWORDS = (
    "/diagnostic",
    "/status",
    "/state",
    "/event",
    "/fault",
    "/health",
    "/rosout",
    "/log",
)


@dataclass
class RunningStats:
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    min: float | None = None
    max: float | None = None

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            return
        if self.min is None or value < self.min:
            self.min = value
        if self.max is None or value > self.max:
            self.max = value
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    def to_dict(self) -> dict[str, float | int | None]:
        if self.count == 0:
            return {
                "count": 0,
                "mean": None,
                "std": None,
                "min": None,
                "max": None,
            }
        std = math.sqrt(self.m2 / self.count)
        return {
            "count": self.count,
            "mean": self.mean,
            "std": std,
            "min": self.min,
            "max": self.max,
        }


@dataclass
class TopicWindowState:
    msgtype: str
    klass: str
    count: int = 0
    first_ts_ns: int | None = None
    last_ts_ns: int | None = None
    prev_ts_ns: int | None = None
    decode_errors: int = 0
    sampled_messages: int = 0
    inter_arrival_s: RunningStats = field(default_factory=RunningStats)
    payload_bytes: RunningStats = field(default_factory=RunningStats)
    status_counter: Counter[str] = field(default_factory=Counter)
    numeric_features: dict[str, RunningStats] = field(default_factory=dict)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build all-topic baseline profile from a non-failure time window "
            "(seconds from bag start)."
        )
    )
    parser.add_argument(
        "bag_path",
        type=Path,
        help="Path to a .mcap/.db3 bag file (or ROS 2 bag directory).",
    )
    parser.add_argument(
        "--start",
        type=float,
        default=0.0,
        help="Window start in seconds from bag start (default: 0.0).",
    )
    parser.add_argument(
        "--end",
        type=float,
        default=None,
        help="Window end in seconds from bag start (default: bag end).",
    )
    parser.add_argument(
        "--output",
        "-o",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help="Output JSON file path (default: baseline_profile.json).",
    )
    parser.add_argument(
        "--value-sample-stride",
        type=int,
        default=20,
        help=(
            "Decode every Nth message per topic for value features "
            "(default: 20, use 1 for full decode)."
        ),
    )
    parser.add_argument(
        "--max-status-values",
        type=int,
        default=20,
        help=(
            "Max distinct status values tracked per topic "
            "(default: 20; additional values are grouped into <other>)."
        ),
    )
    return parser.parse_args(argv)


def validate_bag_path(bag_path: Path) -> Path:
    if not bag_path.exists():
        raise FileNotFoundError(f"Bag path does not exist: {bag_path}")

    if bag_path.is_dir():
        if not (bag_path / "metadata.yaml").is_file():
            raise ValueError(f"Directory does not contain metadata.yaml: {bag_path}")
        return bag_path

    if not bag_path.is_file() or bag_path.suffix.lower() not in SUPPORTED_EXTENSIONS:
        raise ValueError(f"Expected a .mcap or .db3 file path, got: {bag_path}")

    return bag_path


def validate_options(start_s: float, end_s: float | None, stride: int, max_status: int) -> None:
    if not math.isfinite(start_s) or start_s < 0:
        raise ValueError(f"--start must be a finite non-negative number, got {start_s}")
    if end_s is not None:
        if not math.isfinite(end_s):
            raise ValueError(f"--end must be finite, got {end_s}")
        if end_s < start_s:
            raise ValueError(f"--end ({end_s}) must be >= --start ({start_s})")
    if stride < 1:
        raise ValueError(f"--value-sample-stride must be >= 1, got {stride}")
    if max_status < 1:
        raise ValueError(f"--max-status-values must be >= 1, got {max_status}")


def classify_topic(topic: str, msgtype: str, avg_hz: float) -> str:
    topic_l = topic.lower()

    if msgtype in BIG_DATA_TYPES or any(k in topic_l for k in BIG_DATA_KEYWORDS):
        return "big_data"
    if msgtype in STATUS_TYPES or any(k in topic_l for k in STATUS_KEYWORDS):
        return "status_text"
    if avg_hz >= 8.0:
        return "smooth_numeric"
    return "slow_drifting"


def make_topic_inventory(
    reader: AnyReader,
    duration_s: float,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    inventory: list[dict[str, Any]] = []
    topic_to_class: dict[str, str] = {}
    for topic_name, topic_info in sorted(reader.topics.items()):
        msgtype = topic_info.msgtype or ", ".join(sorted({c.msgtype for c in topic_info.connections}))
        msgcount = int(topic_info.msgcount)
        avg_hz = (msgcount / duration_s) if duration_s > 0 else 0.0
        klass = classify_topic(topic_name, msgtype or "<unknown>", avg_hz)
        inventory.append(
            {
                "topic": topic_name,
                "message_type": msgtype or "<unknown>",
                "count": msgcount,
                "avg_hz": avg_hz,
                "class": klass,
            }
        )
        topic_to_class[topic_name] = klass
    return inventory, topic_to_class


def status_repr(msg: Any) -> str:
    if hasattr(msg, "data"):
        return f"data={getattr(msg, 'data')}"
    if hasattr(msg, "level") and hasattr(msg, "name"):
        level = getattr(msg, "level")
        name = getattr(msg, "name")
        message = getattr(msg, "message", "")
        return f"{name}|level={level}|msg={message}"
    raw = repr(msg)
    if len(raw) > 160:
        return raw[:157] + "..."
    return raw


def update_numeric_feature(features: dict[str, RunningStats], key: str, value: float) -> None:
    if key not in features:
        features[key] = RunningStats()
    features[key].update(value)


def is_numeric_scalar(obj: Any) -> bool:
    return isinstance(obj, (int, float)) and not isinstance(obj, bool)


def extract_numeric_features(
    obj: Any,
    out: dict[str, RunningStats],
    prefix: str = "msg",
    depth: int = 0,
    max_depth: int = 5,
    max_items: int = 8,
) -> None:
    if depth > max_depth or obj is None:
        return

    if is_numeric_scalar(obj):
        update_numeric_feature(out, prefix, float(obj))
        return

    if isinstance(obj, (str, bytes, bytearray, bool)):
        return

    if isinstance(obj, (list, tuple)):
        if not obj:
            return
        numeric_vals = [
            float(v)
            for v in obj
            if is_numeric_scalar(v) and math.isfinite(float(v))
        ]
        if numeric_vals:
            mean_val = sum(numeric_vals) / len(numeric_vals)
            min_val = min(numeric_vals)
            max_val = max(numeric_vals)
            update_numeric_feature(out, f"{prefix}.arr_mean", mean_val)
            update_numeric_feature(out, f"{prefix}.arr_min", min_val)
            update_numeric_feature(out, f"{prefix}.arr_max", max_val)
            return
        for idx, item in enumerate(obj[:max_items]):
            extract_numeric_features(
                item,
                out,
                prefix=f"{prefix}[{idx}]",
                depth=depth + 1,
                max_depth=max_depth,
                max_items=max_items,
            )
        return

    if is_dataclass(obj):
        for f in fields(obj):
            extract_numeric_features(
                getattr(obj, f.name),
                out,
                prefix=f"{prefix}.{f.name}",
                depth=depth + 1,
                max_depth=max_depth,
                max_items=max_items,
            )
        return

    if hasattr(obj, "__dict__"):
        for name, value in vars(obj).items():
            extract_numeric_features(
                value,
                out,
                prefix=f"{prefix}.{name}",
                depth=depth + 1,
                max_depth=max_depth,
                max_items=max_items,
            )


def compute_window_bounds(
    start_time_ns: int,
    end_time_ns_exclusive: int,
    start_s: float,
    end_s: float | None,
) -> tuple[int, int]:
    window_start_ns = start_time_ns + int(start_s * 1e9)
    if end_s is None:
        window_end_ns = end_time_ns_exclusive
    else:
        window_end_ns = start_time_ns + int(end_s * 1e9)
    if window_end_ns > end_time_ns_exclusive:
        window_end_ns = end_time_ns_exclusive
    if window_start_ns < start_time_ns:
        window_start_ns = start_time_ns
    if window_start_ns >= window_end_ns:
        raise ValueError("Selected window is empty after clamping to bag time range.")
    return window_start_ns, window_end_ns


def build_baseline(
    bag_path: Path,
    start_s: float,
    end_s: float | None,
    value_sample_stride: int,
    max_status_values: int,
) -> dict[str, Any]:
    typestore = get_typestore(Stores.LATEST)
    validated_path = validate_bag_path(bag_path)

    with AnyReader([validated_path], default_typestore=typestore) as reader:
        duration_ns = reader.duration if reader.message_count > 0 and reader.duration > 1 else 0
        duration_s = duration_ns / 1e9
        inventory, topic_to_class = make_topic_inventory(reader, duration_s)

        topic_states: dict[str, TopicWindowState] = {}
        for item in inventory:
            topic = item["topic"]
            msgtype = item["message_type"]
            klass = topic_to_class[topic]
            topic_states[topic] = TopicWindowState(msgtype=msgtype, klass=klass)

        window_start_ns, window_end_ns = compute_window_bounds(
            reader.start_time,
            reader.end_time,
            start_s,
            end_s,
        )

        for conn, timestamp_ns, rawdata in reader.messages(
            connections=reader.connections,
            start=window_start_ns,
            stop=window_end_ns,
        ):
            state = topic_states[conn.topic]
            state.count += 1
            state.payload_bytes.update(float(len(rawdata)))

            if state.first_ts_ns is None:
                state.first_ts_ns = timestamp_ns
            state.last_ts_ns = timestamp_ns

            if state.prev_ts_ns is not None:
                dt_s = (timestamp_ns - state.prev_ts_ns) / 1e9
                if dt_s >= 0:
                    state.inter_arrival_s.update(dt_s)
            state.prev_ts_ns = timestamp_ns

            if state.klass == "big_data":
                continue
            if (state.count - 1) % value_sample_stride != 0:
                continue

            try:
                msg = reader.deserialize(rawdata, conn.msgtype)
            except Exception:
                state.decode_errors += 1
                continue

            state.sampled_messages += 1
            if state.klass == "status_text":
                key = status_repr(msg)
                if key in state.status_counter or len(state.status_counter) < max_status_values:
                    state.status_counter[key] += 1
                else:
                    state.status_counter["<other>"] += 1
            else:
                extract_numeric_features(msg, state.numeric_features)

        window_duration_s = (window_end_ns - window_start_ns) / 1e9
        window_topics: list[dict[str, Any]] = []

        for item in inventory:
            topic = item["topic"]
            state = topic_states[topic]
            avg_hz = (state.count / window_duration_s) if window_duration_s > 0 else 0.0
            payload = {
                "topic": topic,
                "message_type": state.msgtype,
                "class": state.klass,
                "window_count": state.count,
                "window_avg_hz": avg_hz,
                "inter_arrival_s": state.inter_arrival_s.to_dict(),
                "payload_bytes": state.payload_bytes.to_dict(),
                "decode_errors": state.decode_errors,
                "sampled_messages": state.sampled_messages,
            }
            if state.klass == "status_text":
                payload["status_value_counts"] = state.status_counter.most_common(max_status_values)
            elif state.klass in {"smooth_numeric", "slow_drifting"}:
                payload["numeric_features"] = {
                    key: stats.to_dict()
                    for key, stats in sorted(state.numeric_features.items())
                }
            window_topics.append(payload)

        return {
            "bag_path": str(validated_path),
            "duration_s": duration_s,
            "window_seconds": {
                "start": (window_start_ns - reader.start_time) / 1e9,
                "end": (window_end_ns - reader.start_time) / 1e9,
            },
            "value_sample_stride": value_sample_stride,
            "max_status_values": max_status_values,
            "topic_inventory": inventory,
            "window_baseline": {
                "topic_count": len(window_topics),
                "window_duration_s": window_duration_s,
                "topics": window_topics,
            },
        }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate_options(
            args.start,
            args.end,
            args.value_sample_stride,
            args.max_status_values,
        )
        baseline = build_baseline(
            bag_path=args.bag_path,
            start_s=args.start,
            end_s=args.end,
            value_sample_stride=args.value_sample_stride,
            max_status_values=args.max_status_values,
        )
        args.output.write_text(json.dumps(baseline, indent=2), encoding="utf-8")
        print(f"Saved baseline profile to {args.output}")
        print(
            "Window: "
            f"{baseline['window_seconds']['start']:.3f}s -> "
            f"{baseline['window_seconds']['end']:.3f}s"
        )
        print(f"Topics tracked: {baseline['window_baseline']['topic_count']}")
        return 0
    except (FileNotFoundError, ValueError, AnyReaderError, OSError) as err:
        print(f"Error: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
