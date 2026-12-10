#!/usr/bin/env python3
"""Cross-signal fall confirmation with human-readable evidence output."""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from rosbags.highlevel import AnyReader, AnyReaderError
from rosbags.typesys import Stores, get_typestore

from build_baseline import validate_bag_path

DEFAULT_JSON_OUTPUT = Path("fall_confirmation_report.json")
DEFAULT_MD_OUTPUT = Path("fall_confirmation_report.md")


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

    def std(self) -> float:
        if self.count == 0:
            return 0.0
        return math.sqrt(self.m2 / self.count)

    def to_dict(self) -> dict[str, float | int | None]:
        if self.count == 0:
            return {"count": 0, "mean": None, "std": None, "min": None, "max": None}
        return {
            "count": self.count,
            "mean": self.mean,
            "std": self.std(),
            "min": self.min,
            "max": self.max,
        }


@dataclass
class Peak:
    value: float = float("-inf")
    second: int | None = None

    def update(self, value: float, second: int) -> None:
        if value > self.value:
            self.value = value
            self.second = second

    def to_dict(self) -> dict[str, float | int | None]:
        if self.second is None:
            return {"value": None, "second": None}
        return {"value": self.value, "second": self.second}


@dataclass
class JointSecondState:
    max_abs_z: float = 0.0
    joints_over_threshold: set[str] = field(default_factory=set)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Confirm probable falls via cross-signal alignment: IMU impact/rotation, "
            "pose tilt jump, joint-state anomaly burst, and control/transport rate disturbance."
        )
    )
    parser.add_argument("bag_path", type=Path, help="Path to .mcap/.db3 bag file (or ROS 2 bag directory).")
    parser.add_argument("--baseline-start", type=float, required=True, help="Non-failure baseline window start.")
    parser.add_argument("--baseline-end", type=float, required=True, help="Non-failure baseline window end.")
    parser.add_argument("--start", type=float, required=True, help="Suspected event window start.")
    parser.add_argument("--end", type=float, required=True, help="Suspected event window end.")
    parser.add_argument(
        "--imu-topic",
        default="/imu/data",
        help="IMU topic (default: /imu/data).",
    )
    parser.add_argument(
        "--pose-topic",
        default="/slam/odom/high/pose",
        help="Pose topic for tilt estimation (default: /slam/odom/high/pose).",
    )
    parser.add_argument(
        "--joint-topic",
        default="/spot/joint_states",
        help="JointState topic (default: /spot/joint_states).",
    )
    parser.add_argument(
        "--control-topics",
        default="/tf,/behaviour_decollide_straight/state,/slam/odom/tail/pose,/spot/tf",
        help="Comma-separated topics used for rate disturbance confirmation.",
    )
    parser.add_argument(
        "--joint-z-threshold",
        type=float,
        default=3.0,
        help="Per-joint |z| threshold for burst counting (default: 3.0).",
    )
    parser.add_argument(
        "--alignment-band-seconds",
        type=int,
        default=2,
        help="Seconds around anchor for cross-signal alignment (default: 2).",
    )
    parser.add_argument(
        "--all-topics-report",
        type=Path,
        default=None,
        help=(
            "Optional all_topics_anomaly_report.json from check_all_topics.py. "
            "When provided, control-rate evidence is sourced from that report."
        ),
    )
    parser.add_argument(
        "--json-output",
        type=Path,
        default=DEFAULT_JSON_OUTPUT,
        help=f"Structured output JSON path (default: {DEFAULT_JSON_OUTPUT}).",
    )
    parser.add_argument(
        "--markdown-output",
        type=Path,
        default=DEFAULT_MD_OUTPUT,
        help=f"Human-readable markdown output path (default: {DEFAULT_MD_OUTPUT}).",
    )
    return parser.parse_args(argv)


def validate_options(args: argparse.Namespace) -> None:
    for name in ("baseline_start", "baseline_end", "start", "end"):
        value = float(getattr(args, name))
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"--{name.replace('_', '-')} must be finite and >= 0, got {value}")

    if args.baseline_end <= args.baseline_start:
        raise ValueError("--baseline-end must be greater than --baseline-start.")
    if args.end <= args.start:
        raise ValueError("--end must be greater than --start.")
    if args.joint_z_threshold <= 0 or not math.isfinite(args.joint_z_threshold):
        raise ValueError(f"--joint-z-threshold must be positive finite, got {args.joint_z_threshold}")
    if args.alignment_band_seconds < 0:
        raise ValueError("--alignment-band-seconds must be >= 0.")
    if args.all_topics_report is not None and not args.all_topics_report.exists():
        raise FileNotFoundError(f"--all-topics-report not found: {args.all_topics_report}")


def clamp_window(start_s: float, end_s: float, bag_duration_s: float) -> tuple[float, float]:
    if start_s > bag_duration_s:
        raise ValueError(f"Window start {start_s} exceeds bag duration {bag_duration_s:.3f}.")
    clamped_end = min(end_s, bag_duration_s)
    if clamped_end <= start_s:
        raise ValueError("Selected window is empty after clamping to bag duration.")
    return start_s, clamped_end


def quat_to_tilt_deg(x: float, y: float, z: float, w: float) -> float:
    z_component = 1.0 - 2.0 * (x * x + y * y)
    z_component = max(-1.0, min(1.0, z_component))
    return math.degrees(math.acos(z_component))


def zscore(value: float, mean: float, std: float) -> float:
    if std <= 1e-12 or not math.isfinite(std):
        return 0.0
    return (value - mean) / std


def compute_control_rate_anomalies(
    baseline_counts: dict[str, dict[int, int]],
    event_counts: dict[str, dict[int, int]],
) -> list[dict[str, Any]]:
    anomalies: list[dict[str, Any]] = []
    for topic, sec_map in event_counts.items():
        if not sec_map:
            continue
        baseline_values = [float(v) for v in baseline_counts.get(topic, {}).values()]
        if baseline_values:
            expected = sum(baseline_values) / len(baseline_values)
        else:
            expected = 0.0
        if expected <= 0:
            continue

        denom = math.sqrt(expected)
        if denom <= 0:
            continue

        for sec, count in sorted(sec_map.items()):
            z = (float(count) - expected) / denom
            if abs(z) >= 3.5:
                anomalies.append(
                    {
                        "topic": topic,
                        "second": sec,
                        "count": count,
                        "expected_count": expected,
                        "z_score": z,
                        "kind": "rate_spike" if z > 0 else "rate_drop",
                    }
                )
    anomalies.sort(key=lambda x: abs(x["z_score"]), reverse=True)
    return anomalies


def load_control_anomalies_from_all_topics_report(
    report_path: Path | None,
    control_topics: list[str],
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    if report_path is None:
        return [], None

    data = json.loads(report_path.read_text(encoding="utf-8"))
    out: list[dict[str, Any]] = []
    for row in data.get("rate_anomalies", []):
        topic = row.get("topic")
        if not isinstance(topic, str) or topic not in control_topics:
            continue
        score = row.get("z_score", row.get("robust_z"))
        if not isinstance(score, (int, float)):
            continue
        out.append(
            {
                "topic": topic,
                "second": row.get("second"),
                "count": row.get("count"),
                "expected_count": row.get("expected_count", row.get("median_count")),
                "z_score": float(score),
                "kind": row.get("kind", "rate_change"),
                "source_method": row.get("method", "check_all_topics"),
            }
        )
    out.sort(key=lambda x: abs(x["z_score"]), reverse=True)

    integration = {
        "report_path": str(report_path),
        "rate_anomaly_count": len(out),
        "issue_counts": data.get("issue_counts"),
        "summary": data.get("summary"),
    }
    return out, integration


def score_confirmation(
    impact_second: int | None,
    tilt_second: int | None,
    joint_second: int | None,
    control_second: int | None,
    band_s: int,
    impact_present: bool,
    tilt_present: bool,
    joint_present: bool,
    control_present: bool,
) -> tuple[str, dict[str, Any]]:
    seconds = [s for s in (impact_second, tilt_second, joint_second, control_second) if s is not None]
    if not seconds:
        return "candidate", {"anchor_second": None, "aligned_signals": 0, "groups_present": 0}
    anchor_second = int(statistics.median(seconds))

    groups = [
        ("impact", impact_second, impact_present),
        ("posture", tilt_second, tilt_present),
        ("joint", joint_second, joint_present),
        ("control", control_second, control_present),
    ]
    aligned = 0
    present_groups = 0
    for _, sec, present in groups:
        if present:
            present_groups += 1
        if present and sec is not None and abs(sec - anchor_second) <= band_s:
            aligned += 1

    if (impact_present or tilt_present) and aligned >= 3:
        level = "confirmed"
    elif (impact_present or tilt_present) and aligned >= 2:
        level = "probable"
    else:
        level = "candidate"
    return level, {"anchor_second": anchor_second, "aligned_signals": aligned, "groups_present": present_groups}


def analyze_cross_signals(
    bag_path: Path,
    baseline_start_s: float,
    baseline_end_s: float,
    event_start_s: float,
    event_end_s: float,
    imu_topic: str,
    pose_topic: str,
    joint_topic: str,
    control_topics: list[str],
    joint_z_threshold: float,
    alignment_band_seconds: int,
    all_topics_report: Path | None,
) -> dict[str, Any]:
    validated_path = validate_bag_path(bag_path)
    typestore = get_typestore(Stores.LATEST)

    imu_acc_baseline = RunningStats()
    imu_gyro_baseline = RunningStats()
    tilt_baseline = RunningStats()
    joint_baseline_vel: dict[str, RunningStats] = defaultdict(RunningStats)
    joint_baseline_eff: dict[str, RunningStats] = defaultdict(RunningStats)
    baseline_control_counts: dict[str, dict[int, int]] = defaultdict(lambda: defaultdict(int))

    imu_acc_peak = Peak()
    imu_gyro_peak = Peak()
    tilt_peak = Peak()
    event_control_counts: dict[str, dict[int, int]] = defaultdict(lambda: defaultdict(int))
    joint_event_per_second: dict[int, JointSecondState] = defaultdict(JointSecondState)

    all_topics = [imu_topic, pose_topic, joint_topic, *control_topics]
    with AnyReader([validated_path], default_typestore=typestore) as reader:
        bag_duration_s = max(0.0, (reader.end_time - reader.start_time) / 1e9)
        b_start, b_end = clamp_window(baseline_start_s, baseline_end_s, bag_duration_s)
        e_start, e_end = clamp_window(event_start_s, event_end_s, bag_duration_s)

        conns_by_topic: dict[str, list[Any]] = defaultdict(list)
        for conn in reader.connections:
            if conn.topic in all_topics:
                conns_by_topic[conn.topic].append(conn)
        missing = [topic for topic in all_topics if topic not in conns_by_topic]
        if missing:
            raise ValueError(f"Missing required topic(s) in bag: {', '.join(missing)}")
        selected_connections = []
        for topic in all_topics:
            selected_connections.extend(conns_by_topic[topic])

        bag_start_ns = reader.start_time
        b_start_ns = bag_start_ns + int(b_start * 1e9)
        b_end_ns = bag_start_ns + int(b_end * 1e9)
        e_start_ns = bag_start_ns + int(e_start * 1e9)
        e_end_ns = bag_start_ns + int(e_end * 1e9)

        for conn, timestamp_ns, rawdata in reader.messages(
            connections=selected_connections,
            start=b_start_ns,
            stop=b_end_ns,
        ):
            second = int((timestamp_ns - bag_start_ns) / 1e9)
            if conn.topic in control_topics:
                baseline_control_counts[conn.topic][second] += 1

            if conn.topic == imu_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                acc = msg.linear_acceleration
                gyro = msg.angular_velocity
                imu_acc_baseline.update(math.sqrt(acc.x * acc.x + acc.y * acc.y + acc.z * acc.z))
                imu_gyro_baseline.update(math.sqrt(gyro.x * gyro.x + gyro.y * gyro.y + gyro.z * gyro.z))
            elif conn.topic == pose_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                q = msg.pose.orientation
                tilt_baseline.update(quat_to_tilt_deg(q.x, q.y, q.z, q.w))
            elif conn.topic == joint_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                for idx, joint_name in enumerate(msg.name):
                    if idx < len(msg.velocity):
                        joint_baseline_vel[joint_name].update(float(msg.velocity[idx]))
                    if idx < len(msg.effort):
                        joint_baseline_eff[joint_name].update(float(msg.effort[idx]))

        for conn, timestamp_ns, rawdata in reader.messages(
            connections=selected_connections,
            start=e_start_ns,
            stop=e_end_ns,
        ):
            second = int((timestamp_ns - bag_start_ns) / 1e9)
            if conn.topic in control_topics:
                event_control_counts[conn.topic][second] += 1

            if conn.topic == imu_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                acc = msg.linear_acceleration
                gyro = msg.angular_velocity
                imu_acc_peak.update(
                    math.sqrt(acc.x * acc.x + acc.y * acc.y + acc.z * acc.z),
                    second,
                )
                imu_gyro_peak.update(
                    math.sqrt(gyro.x * gyro.x + gyro.y * gyro.y + gyro.z * gyro.z),
                    second,
                )
            elif conn.topic == pose_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                q = msg.pose.orientation
                tilt_peak.update(quat_to_tilt_deg(q.x, q.y, q.z, q.w), second)
            elif conn.topic == joint_topic:
                msg = reader.deserialize(rawdata, conn.msgtype)
                sec_state = joint_event_per_second[second]
                for idx, joint_name in enumerate(msg.name):
                    local_max_z = 0.0
                    if idx < len(msg.velocity):
                        st = joint_baseline_vel[joint_name]
                        if st.count > 10:
                            local_max_z = max(
                                local_max_z,
                                abs(zscore(float(msg.velocity[idx]), st.mean, st.std())),
                            )
                    if idx < len(msg.effort):
                        st = joint_baseline_eff[joint_name]
                        if st.count > 10:
                            local_max_z = max(
                                local_max_z,
                                abs(zscore(float(msg.effort[idx]), st.mean, st.std())),
                            )
                    if local_max_z >= joint_z_threshold:
                        sec_state.joints_over_threshold.add(joint_name)
                    if local_max_z > sec_state.max_abs_z:
                        sec_state.max_abs_z = local_max_z

    local_control_anomalies = compute_control_rate_anomalies(baseline_control_counts, event_control_counts)
    report_control_anomalies, integration_meta = load_control_anomalies_from_all_topics_report(
        all_topics_report,
        control_topics,
    )
    control_anomalies = report_control_anomalies if report_control_anomalies else local_control_anomalies
    top_control = control_anomalies[0] if control_anomalies else None

    joint_summary = []
    for sec, state in joint_event_per_second.items():
        joint_summary.append(
            {
                "second": sec,
                "max_abs_z": state.max_abs_z,
                "joints_over_threshold": len(state.joints_over_threshold),
            }
        )
    joint_summary.sort(key=lambda x: (x["joints_over_threshold"], x["max_abs_z"]), reverse=True)
    top_joint = joint_summary[0] if joint_summary else None

    imu_acc_z = 0.0
    imu_gyro_z = 0.0
    tilt_z = 0.0
    if imu_acc_peak.second is not None:
        imu_acc_z = zscore(imu_acc_peak.value, imu_acc_baseline.mean, imu_acc_baseline.std())
    if imu_gyro_peak.second is not None:
        imu_gyro_z = zscore(imu_gyro_peak.value, imu_gyro_baseline.mean, imu_gyro_baseline.std())
    if tilt_peak.second is not None:
        tilt_z = zscore(tilt_peak.value, tilt_baseline.mean, tilt_baseline.std())

    impact_present = imu_acc_z >= 6.0 or imu_gyro_z >= 6.0
    tilt_present = tilt_z >= 4.0 or (
        tilt_baseline.max is not None and tilt_peak.value >= tilt_baseline.max + 10.0
    )
    joint_present = (
        top_joint is not None
        and top_joint["joints_over_threshold"] >= 8
        and top_joint["max_abs_z"] >= 8.0
    )
    control_present = top_control is not None and abs(top_control["z_score"]) >= 4.0

    confirmation_level, alignment = score_confirmation(
        impact_second=imu_acc_peak.second,
        tilt_second=tilt_peak.second,
        joint_second=(top_joint["second"] if top_joint else None),
        control_second=(top_control["second"] if top_control else None),
        band_s=alignment_band_seconds,
        impact_present=impact_present,
        tilt_present=tilt_present,
        joint_present=joint_present,
        control_present=control_present,
    )

    return {
        "bag_path": str(validated_path),
        "baseline_window_seconds": {"start": baseline_start_s, "end": baseline_end_s},
        "event_window_seconds": {"start": event_start_s, "end": event_end_s},
        "topics": {
            "imu": imu_topic,
            "pose": pose_topic,
            "joint": joint_topic,
            "control": control_topics,
        },
        "thresholds": {
            "joint_z_threshold": joint_z_threshold,
            "alignment_band_seconds": alignment_band_seconds,
        },
        "signals": {
            "imu_baseline": {
                "accel_norm": imu_acc_baseline.to_dict(),
                "gyro_norm": imu_gyro_baseline.to_dict(),
            },
            "imu_event_peak": {
                "accel_norm": imu_acc_peak.to_dict(),
                "gyro_norm": imu_gyro_peak.to_dict(),
                "accel_peak_z": imu_acc_z,
                "gyro_peak_z": imu_gyro_z,
                "impact_present": impact_present,
            },
            "pose_baseline": {"tilt_deg": tilt_baseline.to_dict()},
            "pose_event_peak": {
                "tilt_deg": tilt_peak.to_dict(),
                "tilt_peak_z": tilt_z,
                "tilt_present": tilt_present,
            },
            "joint_event_bursts_top10": joint_summary[:10],
            "joint_present": joint_present,
            "control_rate_anomalies_top10": control_anomalies[:10],
            "control_present": control_present,
            "control_evidence_source": (
                "check_all_topics_report"
                if report_control_anomalies
                else "confirm_fall_internal"
            ),
            "all_topics_integration": integration_meta,
        },
        "confirmation": {
            "level": confirmation_level,
            "alignment": alignment,
        },
    }


def render_human_report(report: dict[str, Any]) -> str:
    sig = report["signals"]
    conf = report["confirmation"]
    imu_peak = sig["imu_event_peak"]
    pose_peak = sig["pose_event_peak"]
    joint_top = sig["joint_event_bursts_top10"][0] if sig["joint_event_bursts_top10"] else None
    anchor_second = conf["alignment"]["anchor_second"]
    joint_near_anchor = None
    if sig["joint_event_bursts_top10"] and anchor_second is not None:
        joint_near_anchor = min(
            sig["joint_event_bursts_top10"],
            key=lambda row: abs(int(row["second"]) - int(anchor_second)),
        )
    control_top = sig["control_rate_anomalies_top10"][0] if sig["control_rate_anomalies_top10"] else None
    integration_meta = sig.get("all_topics_integration")

    def fmt_num(value: Any, digits: int = 2) -> str:
        if value is None:
            return "n/a"
        if isinstance(value, (int, float)):
            return f"{value:.{digits}f}"
        return str(value)

    lines = [
        "# Fall Confirmation Report",
        "",
        f"- Bag: `{report['bag_path']}`",
        (
            "- Baseline window: "
            f"{report['baseline_window_seconds']['start']:.1f}s → "
            f"{report['baseline_window_seconds']['end']:.1f}s"
        ),
        (
            "- Event window: "
            f"{report['event_window_seconds']['start']:.1f}s → "
            f"{report['event_window_seconds']['end']:.1f}s"
        ),
        f"- Cross-signal verdict: **{conf['level'].upper()}**",
        (
            "- Alignment: "
            f"{conf['alignment']['aligned_signals']} aligned signal group(s) "
            f"within ±{report['thresholds']['alignment_band_seconds']}s "
            f"around t≈{conf['alignment']['anchor_second']}s"
        ),
        (
            "- Control evidence source: "
            f"`{sig.get('control_evidence_source', 'confirm_fall_internal')}`"
        ),
        "",
        "## Strong indicators of a fall",
        "",
        "1. **IMU impact + rotation spike**",
        (
            f"   - accel norm peak: **{fmt_num(imu_peak['accel_norm']['value'])}** "
            f"at ~`{imu_peak['accel_norm']['second']}s` "
            f"(z={fmt_num(imu_peak['accel_peak_z'])})"
        ),
        (
            f"   - gyro norm peak: **{fmt_num(imu_peak['gyro_norm']['value'])}** "
            f"at ~`{imu_peak['gyro_norm']['second']}s` "
            f"(z={fmt_num(imu_peak['gyro_peak_z'])})"
        ),
        "",
        "2. **Body tilt jump**",
        (
            f"   - tilt max in event window: **{fmt_num(pose_peak['tilt_deg']['value'])}°** "
            f"(~`{pose_peak['tilt_deg']['second']}s`, z={fmt_num(pose_peak['tilt_peak_z'])})"
        ),
        (
            "   - baseline tilt max: "
            f"**{fmt_num(sig['pose_baseline']['tilt_deg']['max'])}°**"
        ),
        "",
        "3. **Joint-state abnormality burst**",
    ]

    if joint_top is None:
        lines.append("   - no high-confidence joint burst found in event window.")
    else:
        if joint_near_anchor is not None and abs(joint_top["second"] - anchor_second) > 2:
            lines.extend(
                [
                    (
                        f"   - near anchor (~`{anchor_second}s`): burst at "
                        f"`{joint_near_anchor['second']}s` with max `|z|` "
                        f"**{fmt_num(joint_near_anchor['max_abs_z'])}** and "
                        f"**{joint_near_anchor['joints_over_threshold']}** joints above threshold"
                    ),
                    (
                        f"   - strongest overall burst in window was at "
                        f"`{joint_top['second']}s` (can be non-fall maneuver activity)"
                    ),
                ]
            )
        else:
            lines.extend(
                [
                    f"   - strongest burst at ~`{joint_top['second']}s`",
                    f"   - max `|z|`: **{fmt_num(joint_top['max_abs_z'])}**",
                    (
                        "   - joints above threshold in that second: "
                        f"**{joint_top['joints_over_threshold']}**"
                    ),
                ]
            )

    lines.extend(["", "4. **Locomotion/control disturbance signals**"])
    if control_top is None:
        lines.append("   - no control-rate disturbance crossed threshold.")
    else:
        lines.extend(
            [
                (
                    f"   - `{control_top['topic']}` {control_top['kind']} "
                    f"at ~`{control_top['second']}s`"
                ),
                (
                    f"   - observed count: **{control_top['count']}**, expected: "
                    f"**{fmt_num(control_top['expected_count'])}**, "
                    f"z={fmt_num(control_top['z_score'])}"
                ),
            ]
        )

    if integration_meta is not None:
        lines.extend(
            [
                "",
                "## Integrated all-topics context",
                f"- Source report: `{integration_meta.get('report_path')}`",
                f"- Matching control-rate anomalies from report: **{integration_meta.get('rate_anomaly_count')}**",
                f"- Report summary: {integration_meta.get('summary')}",
            ]
        )

    lines.extend(
        [
            "",
            "## Decision logic",
            (
                "- A fall is treated as confirmed only when impact/posture evidence and "
                "at least one independent support signal (joint or control disturbance) "
                "align in time."
            ),
            (
                "- Single-signal spikes are preserved as candidate evidence, not treated "
                "as standalone confirmation."
            ),
        ]
    )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        validate_options(args)
        control_topics = [x.strip() for x in args.control_topics.split(",") if x.strip()]
        if not control_topics:
            raise ValueError("At least one control topic must be provided.")
        report = analyze_cross_signals(
            bag_path=args.bag_path,
            baseline_start_s=args.baseline_start,
            baseline_end_s=args.baseline_end,
            event_start_s=args.start,
            event_end_s=args.end,
            imu_topic=args.imu_topic,
            pose_topic=args.pose_topic,
            joint_topic=args.joint_topic,
            control_topics=control_topics,
            joint_z_threshold=args.joint_z_threshold,
            alignment_band_seconds=args.alignment_band_seconds,
            all_topics_report=args.all_topics_report,
        )
        human_report = render_human_report(report)
    except (FileNotFoundError, ValueError, AnyReaderError, OSError) as err:
        print(f"Error: {err}", file=sys.stderr)
        return 1

    args.json_output.parent.mkdir(parents=True, exist_ok=True)
    args.markdown_output.parent.mkdir(parents=True, exist_ok=True)
    args.json_output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    args.markdown_output.write_text(human_report, encoding="utf-8")
    print(human_report, end="")
    print(f"\nSaved JSON report to {args.json_output}")
    print(f"Saved Markdown report to {args.markdown_output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
