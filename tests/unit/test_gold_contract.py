"""Expected values use hand-derived geometry, independent of feature helpers."""
import copy
import hashlib
import importlib.util
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from osu_coach.features.engine import FEATURE_NAMES, replay_examples, stable_split

CONFIG = {"seed": "validation-fixed", "horizon_ms": 32, "history_ms": 100,
          "max_gap_ms": 100, "label_gap_ms": 50, "max_examples_per_replay": 1000}

_reference_path = Path(__file__).resolve().parents[2]/"scripts/validation/gold_reference.py"
_reference_spec = importlib.util.spec_from_file_location("gold_reference", _reference_path)
_reference = importlib.util.module_from_spec(_reference_spec)
_reference_spec.loader.exec_module(_reference)


def trajectory(times, position=lambda t: (2*t, -3*t), keys=None):
    events = []
    previous = 0
    for index, time in enumerate(times):
        x, y = position(time)
        events.append(dict(raw_event_index=index, frame_kind="cursor", dt_raw_ms=time-previous,
            t_raw_replay_ms=time, x_raw=x, y_raw=y, keys_raw=0 if keys is None else keys[index]))
        previous = time
    return events


class GoldContractTests(unittest.TestCase):
    def test_stationary_motion(self):
        examples, stats = replay_examples("stationary", trajectory(range(10, 151, 10), lambda t: (17, 29)), CONFIG)
        self.assertGreater(len(examples), 0)
        for example in examples:
            self.assertEqual(example["features"][:12], [17.,29.,0.,0.,10.,0.,0.,0.,0.,10.,0.,0.])
            self.assertEqual([example["target_x"], example["target_y"]], [17,29])
        self.assertEqual(stats["selected_examples"], len(examples))

    def test_irregular_linear_target_and_vector(self):
        examples, _ = replay_examples("line", trajectory([10,20,35,50,80,100]), CONFIG)
        anchor = next(example for example in examples if example["t_anchor_ms"] == 35)
        self.assertEqual(anchor["features"][:12], [70,-105,30,-45,15,2,-3,20,-30,10,2,-3])
        self.assertEqual(anchor["target_time_ms"], 67)
        self.assertEqual([anchor["label_left_raw_event_index"],anchor["label_right_raw_event_index"]], [3,4])
        self.assertAlmostEqual(anchor["label_weight_right"], 17/30)
        self.assertAlmostEqual(anchor["target_x"], 134)
        self.assertAlmostEqual(anchor["target_y"], -201)

    def test_exact_target_and_strictly_future_bracket(self):
        examples, _ = replay_examples("exact", trajectory([10,20,30,46,62,78,94]), CONFIG)
        exact = next(example for example in examples if example["t_anchor_ms"] == 30)
        self.assertEqual(exact["label_kind"], "exact")
        self.assertEqual(exact["target_time_ms"], 62)
        self.assertEqual(exact["label_left_raw_event_index"], 4)
        self.assertEqual(exact["label_right_raw_event_index"], 4)
        for example in examples:
            self.assertGreater(example["label_left_raw_event_index"], example["anchor_raw_event_index"])

    def test_wide_bracket_and_anchor_as_left_are_excluded(self):
        examples, stats = replay_examples("wide", trajectory([10,20,30,40,100]), CONFIG)
        self.assertEqual(examples, [])
        self.assertGreater(stats["excluded_target"], 0)

    def test_future_mutation_cannot_change_anchor_features(self):
        events = trajectory([10,20,35,50,80,100])
        before, _ = replay_examples("leak", events, CONFIG)
        changed = copy.deepcopy(events)
        changed[4]["x_raw"] += 90
        changed[4]["y_raw"] -= 30
        after, _ = replay_examples("leak", changed, CONFIG)
        before = next(example for example in before if example["t_anchor_ms"] == 35)
        after = next(example for example in after if example["t_anchor_ms"] == 35)
        self.assertEqual(before["features"], after["features"])
        self.assertEqual(before["example_id"], after["example_id"])
        self.assertNotEqual(before["target_x"], after["target_x"])

    def test_mutation_outside_target_bracket_changes_neither(self):
        events = trajectory([10,20,35,50,80,100])
        before, _ = replay_examples("local", events, CONFIG)
        events[-1]["x_raw"] += 10000
        after, _ = replay_examples("local", events, CONFIG)
        before = next(example for example in before if example["t_anchor_ms"] == 35)
        after = next(example for example in after if example["t_anchor_ms"] == 35)
        self.assertEqual(before, after)

    def test_zero_negative_gap_and_nonfinite_break_history(self):
        for invalid in ("zero", "negative", "gap", "nonfinite", "special"):
            events = trajectory(list(range(10, 201, 10)))
            if invalid == "zero": events[5]["dt_raw_ms"] = 0
            elif invalid == "negative": events[5]["dt_raw_ms"] = -1
            elif invalid == "gap": events[5]["dt_raw_ms"] = 101
            elif invalid == "nonfinite": events[5]["x_raw"] = float("nan")
            else: events[5]["frame_kind"] = "rng_seed"
            examples, stats = replay_examples("boundary", events, CONFIG)
            for example in examples:
                anchor = example["anchor_raw_event_index"]
                self.assertNotIn(anchor, [5,6,7])
                self.assertFalse(anchor < 5 < example["label_right_raw_event_index"])
            reasons = ["excluded_nonfinite","excluded_nonpositive_dt","excluded_gap","excluded_history","excluded_target","eligible_before_cap"]
            self.assertEqual(stats["cursor_candidates"], sum(stats[key] for key in reasons))
            self.assertEqual(stats["eligible_before_cap"], stats["selected_examples"]+stats["excluded_cap"])

    def test_keyboard_bits_are_states_without_required_mouse_bit(self):
        events = trajectory(range(10, 201, 10), keys=[4,5,8,10,16,0,31,0,4,0,8,0,16,0,0,0,0,0,0,0])
        examples, _ = replay_examples("keys", events, CONFIG)
        anchor = next(example for example in examples if example["anchor_raw_event_index"] == 2)
        self.assertEqual(anchor["features"][12:], [0,0,0,1,0])  # raw8 is K2 despite no M2.
        self.assertEqual(FEATURE_NAMES[12:], ["m1_down","m2_down","k1_down","k2_down","smoke_down"])

    def test_raw_order_is_not_replaced_by_timestamp_order(self):
        events = trajectory(range(10, 201, 10))
        reversed_input = list(reversed(events))
        self.assertEqual(replay_examples("order", events, CONFIG), replay_examples("order", reversed_input, CONFIG))

    def test_sampling_cap_is_deterministic(self):
        events = trajectory(range(10, 1001, 10))
        config = dict(CONFIG, max_examples_per_replay=3)
        first, stats = replay_examples("cap", events, config)
        second, _ = replay_examples("cap", events, config)
        self.assertEqual(first, second)
        self.assertEqual(len(first), 3)
        self.assertGreater(stats["excluded_cap"], 0)
        self.assertEqual(stats["eligible_before_cap"], 3+stats["excluded_cap"])

    def test_split_uses_stable_replay_hash_not_frame_or_label(self):
        for identifier in ["a", "b", "c", "d", "alias-content"]:
            bucket = int(hashlib.sha256((CONFIG["seed"]+":"+identifier).encode()).hexdigest(),16)%100
            expected = "train" if bucket < 70 else "validation" if bucket < 85 else "test"
            self.assertEqual(stable_split(identifier, CONFIG["seed"]), expected)
            examples, _ = replay_examples(identifier, trajectory(range(10,201,10)), CONFIG)
            self.assertEqual({example["split"] for example in examples}, {expected})

    def test_independent_gold_auditor_checks_values_and_rejects_tampering(self):
        events = trajectory([10,20,35,50,80,100])
        examples, _ = replay_examples("audit", events, CONFIG)
        example = next(item for item in examples if item["t_anchor_ms"] == 35)
        raw = {event["raw_event_index"]:event for event in events}
        self.assertEqual(_reference.validate_example(example,raw,CONFIG)["features_checked"],17)
        for field in ("features", "target_x", "label_weight_right", "target_time_ms"):
            altered = copy.deepcopy(example)
            if field == "features": altered[field][5] += 1
            else: altered[field] += 1
            with self.subTest(field=field), self.assertRaises(AssertionError):
                _reference.validate_example(altered,raw,CONFIG)


if __name__ == "__main__":
    unittest.main()
