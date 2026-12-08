"""Independent metric arithmetic for bounded prediction audits (stdlib only).

Percentile uses the nearest-rank definition: sorted distances[ceil(q*n)-1].
Macro RMSE averages per-replay spatial RMSE, not coordinate RMSEs.
"""
from collections import defaultdict
import math


def _summary(errors):
    n = len(errors)
    if not n:
        raise ValueError("no evaluable predictions")
    dx = [error[0] for error in errors]
    dy = [error[1] for error in errors]
    distances = sorted(math.hypot(x, y) for x, y in errors)
    return {
        "n_examples": n,
        "mae_x": math.fsum(abs(x) for x in dx) / n,
        "mae_y": math.fsum(abs(y) for y in dy) / n,
        "mean_euclidean_error": math.fsum(distances) / n,
        "spatial_rmse": math.sqrt(math.fsum(x*x+y*y for x, y in errors) / n),
        "p95_euclidean_error": distances[math.ceil(0.95*n)-1],
    }


def summarize_predictions(rows, max_rows=200_000):
    """Rows require replay_id, target_x/y and prediction_x/y, all finite."""
    grouped = defaultdict(list)
    all_errors = []
    for index, row in enumerate(rows):
        if index >= max_rows:
            raise ValueError("independent metric audit row limit exceeded")
        values = [float(row[key]) for key in ("target_x", "target_y", "prediction_x", "prediction_y")]
        if not all(math.isfinite(value) for value in values):
            raise ValueError("nonfinite prediction or target")
        error = (values[2] - values[0], values[3] - values[1])
        all_errors.append(error)
        grouped[row["replay_id"]].append(error)
    micro = _summary(all_errors)
    per_replay = {key: _summary(errors) for key, errors in grouped.items()}
    macro = {name: math.fsum(values[name] for values in per_replay.values()) / len(per_replay)
             for name in ("mae_x", "mae_y", "mean_euclidean_error", "spatial_rmse", "p95_euclidean_error")}
    return {"n_replays": len(grouped), "micro": micro, "macro": macro,
            "p95_method": "nearest_rank", "per_replay": per_replay}
