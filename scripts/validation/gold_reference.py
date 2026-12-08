"""Recompute one published Gold example from raw Silver neighbours.

No production transformation helper is imported. Raw ordinal adjacency and all
intermediate rows are checked so invalid events cannot be skipped to bridge gaps.
"""
import math


def validate_example(example: dict, frames_by_ordinal: dict, ml: dict,
                     abs_tolerance: float = 1e-8) -> dict:
    anchor = int(example["anchor_raw_event_index"])
    left = int(example["label_left_raw_event_index"])
    right = int(example["label_right_raw_event_index"])
    if not left > anchor or not right >= left:
        raise AssertionError("target bracket must be strictly after anchor")
    rows = [frames_by_ordinal[i] for i in range(anchor-2, right+1)]
    if any(row["frame_kind"] != "cursor" for row in rows):
        raise AssertionError("example crosses special event")
    if any(row["dt_raw_ms"] <= 0 or row["dt_raw_ms"] > ml["max_gap_ms"] for row in rows):
        raise AssertionError("example crosses nonpositive dt or gap")
    if any(not all(math.isfinite(float(row[field])) for field in ("x_raw","y_raw","t_raw_replay_ms")) for row in rows):
        raise AssertionError("example crosses nonfinite event")
    if any(a["t_raw_replay_ms"] >= b["t_raw_replay_ms"] for a,b in zip(rows, rows[1:])):
        raise AssertionError("example crosses time reversal")
    first, previous, current = (frames_by_ordinal[i] for i in (anchor-2, anchor-1, anchor))
    if current["t_raw_replay_ms"] - first["t_raw_replay_ms"] > ml["history_ms"]:
        raise AssertionError("history exceeds bound")
    dt = current["t_raw_replay_ms"] - previous["t_raw_replay_ms"]
    prev_dt = previous["t_raw_replay_ms"] - first["t_raw_replay_ms"]
    dx,dy = current["x_raw"]-previous["x_raw"], current["y_raw"]-previous["y_raw"]
    pdx,pdy = previous["x_raw"]-first["x_raw"], previous["y_raw"]-first["y_raw"]
    vector = [current["x_raw"],current["y_raw"],dx,dy,dt,dx/dt,dy/dt,pdx,pdy,prev_dt,pdx/prev_dt,pdy/prev_dt]
    vector += [float(bool(current["keys_raw"] & (1<<bit))) for bit in range(5)]
    if len(example["features"]) != len(vector) or not all(math.isclose(float(a),float(b),abs_tol=abs_tolerance,rel_tol=1e-10) for a,b in zip(example["features"],vector)):
        raise AssertionError("causal vector mismatch")
    lrow, rrow = frames_by_ordinal[left], frames_by_ordinal[right]
    target_time = current["t_raw_replay_ms"] + ml["horizon_ms"]
    if example["t_anchor_ms"] != current["t_raw_replay_ms"] or example["target_time_ms"] != target_time:
        raise AssertionError("fixed horizon or anchor mismatch")
    if left == right:
        if target_time != lrow["t_raw_replay_ms"] or example["label_kind"] != "exact":
            raise AssertionError("invalid exact target")
        weight = 0.
    else:
        ltime, rtime = lrow["t_raw_replay_ms"], rrow["t_raw_replay_ms"]
        if not ltime < target_time < rtime or rtime-ltime > ml["label_gap_ms"] or right != left+1:
            raise AssertionError("invalid interpolation bracket")
        weight = (target_time-ltime)/(rtime-ltime)
    expected_x = lrow["x_raw"] + weight*(rrow["x_raw"]-lrow["x_raw"])
    expected_y = lrow["y_raw"] + weight*(rrow["y_raw"]-lrow["y_raw"])
    for actual, expected in ((example["target_x"],expected_x),(example["target_y"],expected_y),(example["label_weight_right"],weight)):
        if not math.isclose(float(actual),float(expected),abs_tol=abs_tolerance,rel_tol=1e-10):
            raise AssertionError("target value or weight mismatch")
    return {"features_checked": len(vector), "label_kind": example["label_kind"], "anchor_raw_event_index": anchor}
