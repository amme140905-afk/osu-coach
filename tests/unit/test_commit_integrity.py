"""Filesystem commit protocol using owned temporary bytes, without Spark."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"src"))
from osu_coach.storage.commits import atomic_json, committed, publish


class CommitIntegrityTests(unittest.TestCase):
    def setUp(self):
        self.temporary=tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)
        self.stage=self.root/"staging";self.stage.mkdir()
        # Deliberately bytes, not a real Parquet table: this unit tests checksums
        # and publication; Spark roundtrip is covered by the integration suite.
        (self.stage/"synthetic.parquet").write_bytes(b"owned-synthetic-checksum-input")
        self.destination=self.root/"published"

    def test_publish_then_validate_and_detect_tampering(self):
        publish(self.stage,self.destination,{"schema_version":"test"})
        self.assertFalse(self.stage.exists())
        self.assertIsNotNone(committed(self.destination))
        (self.destination/"synthetic.parquet").write_bytes(b"tampered-owned-fixture")
        self.assertIsNone(committed(self.destination))

    def test_uncommitted_staging_not_visible_and_extra_file_rejected(self):
        self.assertIsNone(committed(self.stage))
        publish(self.stage,self.destination,{})
        (self.destination/"extra.parquet").write_bytes(b"unexpected")
        self.assertIsNone(committed(self.destination))

    def test_invalid_manifest_json_and_wrong_container_type(self):
        self.destination.mkdir()
        for value in ('{"truncated":','[]','null','{"parquet_sha256":[]}'):
            with self.subTest(value=value):
                (self.destination/"_COMMIT.json").write_text(value)
                self.assertIsNone(committed(self.destination))

    def test_atomic_json_leaves_complete_file_without_temp_alias(self):
        target=self.root/"records/state.json"
        atomic_json(target,{"n":1})
        atomic_json(target,{"n":2})
        self.assertEqual(json.loads(target.read_text()),{"n":2})
        self.assertEqual(list(target.parent.iterdir()),[target])


if __name__=="__main__":unittest.main()
