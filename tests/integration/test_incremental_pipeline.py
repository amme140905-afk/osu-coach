"""Opt-in Spark recovery test on synthetic sources; run as one sequential job.

OSU_COACH_INTEGRATION=1 PYTHONPATH=src .venv/bin/python -m unittest discover
    -s tests/integration -v
No original dataset writes. All fixtures/output live in an owned temp directory
under configured external scratch. The normal project job lock is held throughout.
"""
from contextlib import ExitStack
import copy
import csv
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/"src"))
sys.path.insert(0, str(ROOT/"tests/unit"))
from test_osr_reference import osr


@unittest.skipUnless(os.environ.get("OSU_COACH_INTEGRATION") == "1", "Spark integration requires explicit sequential turn")
class IncrementalPipelineIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from osu_coach.config import load_config, ensure_resources
        from osu_coach.runtime import job_lock, make_spark
        from osu_coach.ingestion.engine import process_silver, ingest_bronze, read_silver
        cls.process = staticmethod(process_silver)
        cls.bronze = staticmethod(ingest_bronze)
        cls.read = staticmethod(read_silver)
        cls.stack = ExitStack()
        base = load_config(os.environ.get("OSU_COACH_CONFIG", str(ROOT/"configs/local.toml")))
        cls.stack.enter_context(job_lock(base))
        fixture_root=Path(os.environ.get("OSU_COACH_INTEGRATION_TMP",base["paths"]["tmp"])).resolve()
        fixture_root.mkdir(parents=True,exist_ok=True)
        cls.temp = Path(cls.stack.enter_context(tempfile.TemporaryDirectory(prefix="validation-incremental-", dir=fixture_root)))
        cls.cfg = copy.deepcopy(base)
        if "OSU_COACH_INTEGRATION_TMP" in os.environ:
            # This override is only for tiny owned fixtures, never real layers.
            # Preserve 3 GiB on the fixture filesystem as well as internal disk.
            cls.cfg["resources"]["reserve_external_bytes"]=3*1024**3
        source = cls.temp/"source"
        output = cls.temp/"derived"
        source.mkdir(); output.mkdir()
        (source/"replays/osr").mkdir(parents=True)
        cls.cfg["paths"]["input"] = str(source)
        cls.cfg["paths"]["output"] = str(output)
        for layer in ("bronze","silver","gold","control","tmp","models","reports","benchmarks"):
            cls.cfg["paths"][layer] = str(output/layer)
        cls.cfg["processing"]["batch_size"] = 25
        cls.cfg["spark"]["partitions"] = 1
        cls.cfg["spark"]["master"] = "local[1]"
        ensure_resources(cls.cfg)
        data = [osr(f"0|256|-500|0,-1|256|-500|0,{10+i}|{i+1}|2|5,10|3|4|10,-12345|0|0|0,".encode()) for i in range(3)]
        data.append(b"corrupt-synthetic-osr")
        headers = json.loads((ROOT/"docs/data/discovery_inventory.json").read_text())["index"]["header"]
        with (source/"index.csv").open("w",newline="") as stream:
            writer = csv.DictWriter(stream,fieldnames=headers); writer.writeheader()
            for i, content in enumerate(data):
                digest = hashlib.md5(content).hexdigest()
                (source/"replays/osr"/(digest+".osr")).write_bytes(content)
                row = {key:"" for key in headers}
                row.update({"":str(i),"replayHash":digest,"beatmapHash":"a"*32,"mods":"576","playerName":"synthetic-private","summary":"synthetic-summary","osrReplayUrl":"synthetic-url"})
                writer.writerow(row)
        cls.spark = make_spark(cls.cfg,threads=1)
        cls.stack.callback(cls.spark.stop)

    @classmethod
    def tearDownClass(cls):
        cls.stack.close()

    def test_incremental_recovery_corruption_and_quarantine(self):
        evidence = []
        bronze = self.bronze(self.spark,self.cfg)
        columns = self.spark.read.parquet(bronze["index_path"]).columns
        self.assertNotIn("playerName",columns)
        self.assertNotIn("summary",columns)
        self.assertNotIn("osrReplayUrl",columns)
        self.assertEqual(bronze["metrics"]["index_rows"],4)
        first = self.process(self.spark,self.cfg,selection="first",sample_size=1)
        evidence.append({"scenario":"A", "metrics":first["metrics"]})
        self.assertEqual(first["metrics"]["files_attempted"],1)
        expanded = self.process(self.spark,self.cfg,selection="first",sample_size=2)
        evidence.append({"scenario":"A+B", "metrics":expanded["metrics"]})
        self.assertEqual(expanded["metrics"]["files_attempted"],1)
        self.assertEqual(expanded["metrics"]["files_reused"],1)
        self.assertEqual(expanded["metrics"]["replays_effective"],2)
        changed = copy.deepcopy(self.cfg)
        changed["processing"]["batch_size"] = 1
        changed["processing"]["reserve_external_bytes"] = 0
        rerun = self.process(self.spark,changed,selection="first",sample_size=2)
        evidence.append({"scenario":"rerun-resource-change", "metrics":rerun["metrics"]})
        self.assertEqual(rerun["metrics"]["files_attempted"],0)
        self.assertEqual(rerun["metrics"]["files_reused"],2)
        self.assertEqual(rerun["metrics"]["frames_new"],0)
        before_commits = set(Path(self.cfg["paths"]["silver"]).rglob("_COMMIT.json"))
        with self.assertRaisesRegex(RuntimeError,"injected_failure_after_write"):
            self.process(self.spark,self.cfg,selection="first",sample_size=3,fail_after_write=True)
        self.assertEqual(before_commits,set(Path(self.cfg["paths"]["silver"]).rglob("_COMMIT.json")))
        recovered = self.process(self.spark,self.cfg,selection="first",sample_size=3)
        evidence.append({"scenario":"recover-after-unpublished-write", "metrics":recovered["metrics"]})
        self.assertEqual(recovered["metrics"]["files_attempted"],1)
        self.assertEqual(recovered["metrics"]["files_reused"],2)
        frames,replays = self.read(self.spark,recovered)
        self.assertEqual(frames.count(),15)
        self.assertEqual(frames.select("replay_id","raw_event_index").distinct().count(),15)
        self.assertEqual(replays.count(),3)
        # Shrinking scope must not expose extra units in a reusable stored batch.
        shrunk = self.process(self.spark,self.cfg,selection="first",sample_size=1)
        shrunk_frames,shrunk_replays = self.read(self.spark,shrunk)
        self.assertEqual(shrunk_frames.count(),5)
        self.assertEqual(shrunk_replays.count(),1)
        # Corrupt only our owned synthetic output, preserving historical evidence.
        damaged = next(Path(first["frames_paths"][0]).glob("*.parquet"))
        with damaged.open("ab") as stream: stream.write(b"corrupt-owned-output")
        repaired = self.process(self.spark,self.cfg,selection="first",sample_size=3)
        evidence.append({"scenario":"checksum-repair", "metrics":repaired["metrics"]})
        self.assertEqual(repaired["metrics"]["files_attempted"],1)
        self.assertEqual(self.read(self.spark,repaired)[0].count(),15)
        self.assertTrue(damaged.exists())
        # Truncated manifest must also be ignored and rebuilt, not crash the run.
        latest_commit = next(path for path in repaired["batch_commits"] if "-repair-" in path)
        Path(latest_commit).write_text('{"truncated":')
        repaired_again = self.process(self.spark,self.cfg,selection="first",sample_size=3)
        self.assertEqual(repaired_again["metrics"]["files_attempted"],1)
        self.assertEqual(self.read(self.spark,repaired_again)[0].count(),15)
        corrupted_source = self.process(self.spark,self.cfg,selection="first",sample_size=4)
        evidence.append({"scenario":"corrupt-input-recorded", "metrics":corrupted_source["metrics"]})
        self.assertEqual(corrupted_source["metrics"]["files_failed"],1)
        self.assertEqual(corrupted_source["metrics"]["replays_effective"],3)
        self.assertEqual(corrupted_source["metrics"]["files_attempted"],1)
        frames,replays = self.read(self.spark,corrupted_source)
        self.assertEqual(frames.count(),15)
        failures = replays.filter("status != 'ok'").collect()
        self.assertEqual(len(failures),1)
        self.assertTrue(failures[0]["error_code"])
        # Exercise actual shared-batch extras, not only one-source batches.
        shared = copy.deepcopy(self.cfg)
        shared["paths"]["silver"] += "_scope_fixture"
        shared["paths"]["control"] += "_scope_fixture"
        whole_batch = self.process(self.spark,shared,selection="first",sample_size=3)
        self.assertEqual(len(whole_batch["frames_paths"]),1)
        subset = self.process(self.spark,shared,selection="first",sample_size=1)
        self.assertEqual(subset["metrics"]["stored_source_units_in_referenced_batches"],3)
        self.assertEqual(subset["metrics"]["files_reused"],1)
        self.assertEqual(subset["metrics"]["files_attempted"],0)
        subset_frames,subset_replays = self.read(self.spark,subset)
        self.assertEqual(subset_frames.count(),5)
        self.assertEqual(subset_replays.count(),1)
        evidence.append({"scenario":"shared-batch-three-units-shrink-to-one", "metrics":subset["metrics"]})
        report = {"status":"PASS", "fixture_only":True,"scenarios":evidence,
                  "limitations":["Local Spark, single host.","One bounded synthetic integration scenario, no filesystem power-loss test."]}
        (ROOT/"docs/validation/incremental_integration.json").write_text(json.dumps(report,indent=2)+"\n")


if __name__ == "__main__":
    unittest.main()
