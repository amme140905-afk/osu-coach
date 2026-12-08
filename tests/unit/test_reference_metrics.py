"""Known geometric errors distinguish spatial/macro metric definitions."""
import importlib.util
import math
from pathlib import Path
import unittest

MODULE = Path(__file__).resolve().parents[2] / "scripts/validation/reference_metrics.py"
spec = importlib.util.spec_from_file_location("reference_metrics", MODULE)
metrics = importlib.util.module_from_spec(spec)
spec.loader.exec_module(metrics)


def row(replay, x, y):
    return {"replay_id": replay, "target_x": 0., "target_y": 0., "prediction_x": x, "prediction_y": y}


class MetricReferenceTests(unittest.TestCase):
    def test_micro_macro_spatial_errors(self):
        result = metrics.summarize_predictions([row("a", 3, 4), row("a", 0, 0), row("b", 6, 8)])
        self.assertAlmostEqual(result["micro"]["mae_x"], 3.)
        self.assertAlmostEqual(result["micro"]["mae_y"], 4.)
        self.assertAlmostEqual(result["micro"]["mean_euclidean_error"], 5.)
        self.assertAlmostEqual(result["micro"]["spatial_rmse"], math.sqrt(125/3))
        self.assertAlmostEqual(result["macro"]["spatial_rmse"], (math.sqrt(25/2)+10)/2)
        self.assertAlmostEqual(result["macro"]["mean_euclidean_error"], 6.25)
        self.assertEqual(result["micro"]["p95_euclidean_error"], 10.)

    def test_nearest_rank_p95(self):
        result = metrics.summarize_predictions([row("a", x, 0) for x in range(1, 21)])
        self.assertEqual(result["micro"]["p95_euclidean_error"], 19.)

    def test_same_observations_required_and_no_nonfinite_silent_drop(self):
        for bad in (float("nan"), float("inf")):
            with self.assertRaisesRegex(ValueError, "nonfinite"):
                metrics.summarize_predictions([row("a", bad, 0)])
        with self.assertRaisesRegex(ValueError, "no evaluable"):
            metrics.summarize_predictions([])

    def test_audit_memory_budget(self):
        with self.assertRaisesRegex(ValueError, "row limit"):
            metrics.summarize_predictions([row("a", 0, 0)]*3, max_rows=2)


if __name__ == "__main__":
    unittest.main()
