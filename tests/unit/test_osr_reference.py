"""Synthetic format and resource-limit checks; no dataset dependency."""
import hashlib
import importlib.util
import lzma
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest

MODULE = Path(__file__).resolve().parents[2] / "scripts/validation/osr_reference.py"
spec = importlib.util.spec_from_file_location("osr_reference", MODULE)
reference = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reference)


def osr(payload=b"0|256|-500|0,10|1|2|5,-12345|0|0|17,", mode=0):
    def string(value):
        return bytes([11, len(value)]) + value
    header = struct.pack("<Bi", mode, 20200101)
    header += string(b"a" * 32) + string(b"synthetic") + string(b"b" * 32)
    header += struct.pack("<6HiHBI", *([0] * 6), 0, 0, 0, 576)
    header += b"\x00" + struct.pack("<q", 637134336000000000)
    compressed = lzma.compress(payload, format=lzma.FORMAT_ALONE)
    return header + struct.pack("<i", len(compressed)) + compressed + struct.pack("<q", 0)


class ReferenceTests(unittest.TestCase):
    def test_raw_marker_and_seed_are_separate(self):
        data = osr()
        result = reference.audit_bytes(data)
        self.assertEqual(result["counts"]["payload_records"], 3)
        self.assertEqual(result["counts"]["cursor_frames"], 2)
        self.assertEqual(result["counts"]["initial_marker_rows"], 1)
        self.assertEqual(result["rng_seed"], 17)
        self.assertEqual(result["raw_time_sum_ms"], 10)
        self.assertEqual(result["mods_raw"], 576)
        self.assertEqual(result["source_sha256"], hashlib.sha256(data).hexdigest())
        self.assertNotEqual(result["source_sha256"], result["replay_native_md5"])

    def test_temporal_boundaries_are_preserved(self):
        report = reference.audit_bytes(osr(b"0|0|0|0,-1|512|384|10,2|-1|385|16,"))
        self.assertEqual(report["counts"]["zero_dt"], 1)
        self.assertEqual(report["counts"]["negative_dt"], 1)
        self.assertEqual(report["counts"]["xy_outside_playfield"], 1)
        self.assertEqual(report["raw_time_sum_ms"], 1)

    def test_invalid_key_combination_flagged(self):
        report = reference.audit_bytes(osr(b"1|1|2|4,1|1|2|32,"))
        self.assertEqual(report["counts"]["keyboard_without_mouse_bit"], 1)
        self.assertEqual(report["counts"]["unknown_key_bits"], 1)

    def test_truncated_header(self):
        with self.assertRaises(reference.InvalidReplay):
            reference.audit_bytes(osr()[:20])

    def test_invalid_mode(self):
        with self.assertRaises(reference.InvalidReplay):
            reference.audit_bytes(osr(mode=9))

    def test_bad_compression(self):
        data = osr().replace(b"\x5d\x00\x00", b"\xff\xff\xff", 1)
        with self.assertRaises(reference.InvalidReplay):
            reference.audit_bytes(data)

    def test_decoded_budget(self):
        with self.assertRaisesRegex(reference.InvalidReplay, "exceeds limit"):
            reference.audit_bytes(osr(b"1|0|0|0," * 10000), max_decoded_bytes=100)

    def test_invalid_payload(self):
        for payload in (b"1|2|3,", b"bad|1|2|0,", b"1|2|3|0,,1|2|3|0,"):
            with self.subTest(payload=payload), self.assertRaises(reference.InvalidReplay):
                reference.audit_bytes(osr(payload))

    def test_nonfinite_is_quality_flag(self):
        report = reference.audit_bytes(osr(b"1|nan|inf|0,"))
        self.assertEqual(report["counts"]["nonfinite_xy"], 1)

    def test_empty_payload_is_observed(self):
        report = reference.audit_bytes(osr(b""))
        self.assertEqual(report["counts"], {})
        self.assertIsNone(report["xy_minmax"])

    def test_windows_ticks_remain_separate_from_timeline(self):
        report = reference.audit_bytes(osr(b"15|1|2|0,"))
        self.assertEqual(report["timestamp_windows_ticks"], 637134336000000000)
        self.assertEqual(report["raw_time_sum_ms"], 15)

    def test_truncated_compressed_bytes(self):
        with self.assertRaises(reference.InvalidReplay):
            reference.audit_bytes(osr()[:-12])

    def test_source_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.osr"
            path.write_bytes(osr())
            with self.assertRaisesRegex(reference.InvalidReplay, "source exceeds"):
                reference.audit_file(path, max_source_bytes=10)

    def test_audit_refuses_output_in_source(self):
        script = MODULE.parent / "audit_discovery.py"
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "forbidden.json"
            completed = subprocess.run([sys.executable, str(script), "--root", directory,
                "--sample-report", "not-needed.json", "--output", str(output)],
                capture_output=True, text=True)
            self.assertEqual(completed.returncode, 2)
            self.assertIn("outside original dataset", completed.stderr)
            self.assertFalse(output.exists())

    def test_osrparse_marker_policy_if_installed(self):
        try:
            from osrparse import Replay
        except ImportError:
            self.skipTest("osrparse not installed")
        data = osr(b"0|256|-500|0,-25|256|-500|0,35|1|2|5,-12345|0|0|17,")
        raw = reference.audit_bytes(data)
        decoded = Replay.from_string(data)
        self.assertEqual(len(decoded.replay_data), 1)
        self.assertEqual(decoded.rng_seed, 17)
        self.assertEqual(sum(f.time_delta for f in decoded.replay_data), 35)
        self.assertEqual(raw["raw_time_sum_ms"], 10)
        self.assertEqual(raw["counts"]["initial_marker_dt_sum_ms"], -25)


if __name__ == "__main__":
    unittest.main()
