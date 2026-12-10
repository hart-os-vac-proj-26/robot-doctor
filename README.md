# robot-doctor
To read the ROS 2 bags and detect failure.

## Usage

Inspect a `.mcap` or `.db3` ROS 2 bag file using metadata only:

```bash
python3 inspect_bag.py path/to/recording.mcap
python3 inspect_bag.py path/to/recording.db3
```

Build an all-topic baseline profile (`baseline_profile.json`) from a non-failure time window (seconds from bag start). The baseline includes:
- full topic inventory (`topic`, `message type`, `count`, `avg_hz`, `class`)
- per-topic window rate/inter-arrival and payload-size stats
- sampled numeric features for numeric topics
- sampled value frequencies for status/text topics

Topic classes are:
- `smooth_numeric`
- `slow_drifting`
- `status_text`
- `big_data` (image/point-cloud style topics)

```bash
python3 build_baseline.py path/to/recording.mcap --start 300.0 --end 900.0
python3 build_baseline.py path/to/recording.mcap --start 300.0 --end 900.0 --value-sample-stride 10
```

Score joint anomalies against a baseline profile and save a ranked anomaly report:

```bash
python3 check_joints.py path/to/recording.mcap --baseline baseline_profile.json --start 1320 --end 1340
```

`check_joints.py` outputs both machine-scored anomalies and an LLM-friendly explanation block (`overall_summary`, `llm_explanation`, and per-second `explanation` fields).

Detect warnings/errors/anomalies across all topics in a window:

```bash
python3 check_all_topics.py path/to/recording.mcap --start 2400 --end 3000
python3 check_all_topics.py path/to/recording.mcap --start 2400 --end 3000 --baseline baseline_profile.json
```

Generate a human-readable cross-signal fall confirmation report:

```bash
python3 confirm_fall.py path/to/recording.mcap \
  --baseline-start 1280 --baseline-end 2200 \
  --start 2450 --end 2550

# Optional: interface with check_all_topics output
python3 confirm_fall.py path/to/recording.mcap \
  --baseline-start 1280 --baseline-end 2200 \
  --start 2450 --end 2550 \
  --all-topics-report all_topics_anomaly_report.json
```

View decoded messages for all topics (or one topic) in a specific time range:

```bash
python3 view_window.py path/to/recording.mcap --start 1320 --end 1325 --max-messages 200
python3 view_window.py path/to/recording.mcap --start 1320 --end 1325 -o window_messages.jsonl
```


