"""Safe local configuration, resource policy and exclusive job lock."""
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from osu_coach.config import LAYERS, ensure_resources, load_config
from osu_coach.runtime import job_lock


class ConfigRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root/"source").mkdir()
        (self.root/"source/index.csv").write_text("replayHash\n")
        (self.root/"output").mkdir()
        self.config_path = self.root/"local.toml"
        self.template = '''config_version="test-v1"
[paths]
input="source"
output="output"
[resources]
reserve_internal_bytes=0
reserve_external_bytes=0
[spark]
master="local[1]"
partitions=1
driver_memory="1g"
[processing]
batch_size=25
max_source_bytes=2097152
max_decoded_bytes=33554432
lzma_memory_bytes=67108864
seed="synthetic"
[ml]
horizon_ms=32
history_ms=100
max_gap_ms=100
label_gap_ms=50
max_examples_per_replay=1000
seed="synthetic"
reg_param=0.01
max_iter=5
'''

    def load(self, text=None):
        self.config_path.write_text(self.template if text is None else text)
        return load_config(self.config_path)

    def test_relative_paths_resolve_from_config(self):
        cfg = self.load()
        self.assertEqual(cfg["paths"]["input"], str(self.root/"source"))
        self.assertEqual(cfg["paths"]["tmp"], str(self.root/"output/tmp"))
        self.assertFalse((self.root/"source/tmp").exists())

    def test_nested_and_symlink_source_outputs_rejected(self):
        (self.root/"source/derived").mkdir()
        for value in ("source", "source/derived", "."):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "disjoint"):
                self.load(self.template.replace('output="output"', f'output="{value}"'))
        (self.root/"alias").symlink_to(self.root/"source", target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "disjoint"):
            self.load(self.template.replace('output="output"','output="alias"'))

    def test_scratch_override_is_nonsemantic_and_cannot_write_source(self):
        base = self.load()["semantic_config_hash"]
        configured = self.template.replace('[spark]', '[spark]\nscratch_path="scratch/spark"')
        cfg = self.load(configured)
        self.assertEqual(cfg["paths"]["tmp"], str(self.root/"scratch/spark"))
        self.assertEqual(cfg["semantic_config_hash"], base)
        ensure_resources(cfg)
        self.assertTrue((self.root/"scratch/spark").is_dir())
        (self.root/"source-alias").symlink_to(self.root/"source", target_is_directory=True)
        for path in ('source/tmp', 'source-alias/tmp', '.'):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "outside"):
                self.load(configured.replace('scratch/spark', path))

    def test_invalid_temporal_and_processing_limits(self):
        for key in ("horizon_ms", "history_ms", "max_gap_ms", "label_gap_ms", "max_examples_per_replay", "batch_size", "max_source_bytes"):
            lines = [f"{key}=0" if line.startswith(key+"=") else line for line in self.template.splitlines()]
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.load("\n".join(lines))

    def test_resource_changes_do_not_change_semantic_hash(self):
        base = self.load()["semantic_config_hash"]
        text = self.template.replace("batch_size=25", "batch_size=10").replace("partitions=1", "partitions=4").replace("reserve_external_bytes=0", "reserve_external_bytes=100")
        self.assertEqual(base, self.load(text)["semantic_config_hash"])
        self.assertNotEqual(base, self.load(self.template.replace("horizon_ms=32", "horizon_ms=48"))["semantic_config_hash"])

    def test_disk_reserve_failure_does_not_create_layers(self):
        cfg = self.load()
        cfg["resources"]["reserve_external_bytes"] = 1000
        with patch("osu_coach.config.shutil.disk_usage", return_value=shutil._ntuple_diskusage(100,90,10)):
            with self.assertRaisesRegex(RuntimeError, "Insufficient external"):
                ensure_resources(cfg)
        self.assertTrue(all(not Path(cfg["paths"][key]).exists() for key in LAYERS))

    def test_job_lock_rejects_competitor_and_releases(self):
        cfg = self.load()
        with job_lock(cfg):
            with self.assertRaisesRegex(RuntimeError, "already holds"):
                with job_lock(cfg):
                    self.fail("competing job acquired lock")
        with job_lock(cfg):
            pass


if __name__ == "__main__":
    unittest.main()
