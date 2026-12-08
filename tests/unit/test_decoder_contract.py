"""Production decoder compared to raw-format reference and synthetic facts."""
import hashlib
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from osu_coach.decoding.osr import decode_replay
from test_osr_reference import osr, reference


class DecoderContractTests(unittest.TestCase):
    def decode(self, data, **kwargs):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "synthetic.osr"
            path.write_bytes(data)
            before = path.read_bytes()
            result = decode_replay(path, **kwargs)
            self.assertEqual(path.read_bytes(), before)
        return result

    def test_reference_counts_clock_seed_and_native_hashes(self):
        data = osr(b"0|256|-500|0,11492|256|-500|0,10|1|2|4,0|3|4|5,-2|5|6|8,20|7|8|10,-12345|0|0|0,")
        raw = reference.audit_bytes(data)
        result = self.decode(data, index_mods=64, index_replay_hash=hashlib.md5(data).hexdigest(), index_beatmap_hash="a"*32)
        metadata, frames = result["replay"], result["frames"]
        self.assertEqual(metadata["replay_id"], raw["source_sha256"])
        self.assertEqual(metadata["source_bytes"], len(data))
        self.assertEqual(metadata["source_md5"], hashlib.md5(data).hexdigest())
        self.assertEqual(metadata["header_replay_hash"], "b"*32)
        self.assertEqual(metadata["header_beatmap_hash"], "a"*32)
        self.assertEqual(metadata["mods_raw"], 576)
        self.assertEqual(metadata["mods_index"], 64)
        self.assertIn("index_mods_mismatch", metadata["quality_flags"])
        self.assertEqual(metadata["raw_event_count"], raw["counts"]["payload_records"])
        self.assertEqual(metadata["cursor_event_count"], 4)
        self.assertEqual([frame["raw_event_index"] for frame in frames], list(range(7)))
        self.assertEqual([frame["decoder_event_index"] for frame in frames], [None,None,0,1,2,3,None])
        self.assertEqual([frame["frame_kind"] for frame in frames], ["initial_marker"]*2+["cursor"]*4+["rng_seed"])
        self.assertEqual([frame["t_raw_replay_ms"] for frame in frames], [0,11492,11502,11502,11500,11520,None])
        self.assertEqual(frames[-2]["t_raw_replay_ms"], raw["raw_time_sum_ms"])
        self.assertTrue(all(frame["decoder_clock_offset_ms"] == 11492 for frame in frames[2:-1]))
        self.assertEqual(frames[-1]["keys_raw"], 0)  # RNG zero remains present.
        self.assertEqual([frame["keys_raw"] for frame in frames[2:-1]], [4,5,8,10])
        self.assertIn("zero_dt", frames[3]["quality_flags"])
        self.assertIn("negative_dt", frames[4]["quality_flags"])

    def test_nonfinite_outside_and_unknown_bits_preserved(self):
        result = self.decode(osr(b"1|14465|-1|32,2|nan|inf|0,"))
        self.assertEqual(result["frames"][0]["x_raw"], 14465)
        self.assertIn("outside_playfield", result["frames"][0]["quality_flags"])
        self.assertIn("unknown_key_bits", result["frames"][0]["quality_flags"])
        self.assertIn("nonfinite_xy", result["frames"][1]["quality_flags"])

    def test_content_identity_and_determinism(self):
        data = osr()
        first = self.decode(data)
        self.assertEqual(first, self.decode(data))
        self.assertNotEqual(first["replay"]["replay_id"], self.decode(osr(b"10|20|30|0,"))["replay"]["replay_id"])

    def test_hash_discrepancy_is_explicit(self):
        metadata = self.decode(osr(), index_replay_hash="0"*32, index_beatmap_hash="c"*32)["replay"]
        self.assertIn("index_source_md5_mismatch", metadata["quality_flags"])
        self.assertIn("index_beatmap_hash_mismatch", metadata["quality_flags"])

    def test_source_and_expansion_limits(self):
        with self.assertRaisesRegex(ValueError, "source_bytes_limit"):
            self.decode(osr(), max_source_bytes=10)
        with self.assertRaisesRegex(ValueError, "decoded_bytes_limit"):
            self.decode(osr(b"1|0|0|0,"*10000), max_decoded_bytes=100)

    def test_corrupt_and_truncated_rejected(self):
        for data in (b"", osr()[:20], osr()[:-12], osr(b"invalid,")):
            with self.subTest(length=len(data)), self.assertRaises(Exception):
                self.decode(data)

    def test_nonstandard_mode_is_explicitly_unsupported(self):
        with self.assertRaisesRegex(ValueError, "unsupported_game_mode"):
            self.decode(osr(mode=1))

    def test_int64_bounds_rejected_before_spark_serialization(self):
        payloads = [f"{2**63}|1|2|0,", f"{-2**63-1}|1|2|0,",
                    f"1|1|2|{2**63},", f"{2**63-1}|1|2|0,1|1|2|0,",
                    f"1|1|2|0,-12345|0|0|{2**63},"]
        for payload in payloads:
            with self.subTest(payload=payload), self.assertRaisesRegex(ValueError,"raw_int64_out_of_range"):
                self.decode(osr(payload.encode()))


if __name__ == "__main__":
    unittest.main()
