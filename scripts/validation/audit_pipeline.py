#!/usr/bin/env python3
"""Independent bounded audit of published Parquet and cursor evaluation.

Uses Spark only to read/join/aggregate published tables. Reference clocks,
features, labels and metric arithmetic do not call transformation helpers.
One project job lock prevents concurrent intensive jobs.
"""
from collections import defaultdict
import csv
import hashlib
import json
import math
import shutil
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/"src"))
from gold_reference import validate_example
from osr_reference import audit_file
from reference_metrics import summarize_predictions


def require(condition, description, checks):
    if not condition:
        raise AssertionError(description)
    checks.append(description)


def scoped_silver(spark, manifest):
    """Apply persisted source→batch assignments independently, no dedup helper."""
    from pyspark.sql import functions as F
    frames = replays = None
    for part in manifest["batch_selections"]:
        frame_part = spark.read.parquet(part["frames_path"]).where(F.col("replay_id").isin(part["replay_ids"]))
        replay_part = spark.read.parquet(part["replays_path"]).where(F.col("source_relative_path").isin(part["relative_paths"]))
        frames = frame_part if frames is None else frames.unionByName(frame_part)
        replays = replay_part if replays is None else replays.unionByName(replay_part)
    return frames, replays


def checksum_commits(silver, max_bytes=512*1024**2):
    bytes_checked = files_checked = 0
    for name in silver["batch_commits"]:
        manifest_path = Path(name)
        manifest = json.loads(manifest_path.read_text())
        expected = manifest["parquet_sha256"]
        actual_paths = {str(path.relative_to(manifest_path.parent)) for path in manifest_path.parent.rglob("*.parquet")}
        if set(expected) != actual_paths:
            raise AssertionError("published checksum file set differs")
        for relative, expected_hash in expected.items():
            path = manifest_path.parent/relative
            if path.resolve().is_relative_to(manifest_path.parent.resolve()) is False:
                raise AssertionError("checksum path escapes commit")
            bytes_checked += path.stat().st_size
            if bytes_checked > max_bytes:
                raise ValueError("checksum audit byte budget exceeded")
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for chunk in iter(lambda:stream.read(1024*1024),b""):
                    digest.update(chunk)
            if digest.hexdigest() != expected_hash:
                raise AssertionError("published Parquet checksum mismatch")
            files_checked += 1
    return {"parquet_files_checked":files_checked,"parquet_bytes_checked":bytes_checked}


def checksum_artifacts(manifest, max_bytes=512*1024**2):
    """Verify Gold/model artifacts from bytes, without publication helpers."""
    directory=Path(manifest["output_path"])
    expected=manifest.get("artifact_checksums")
    if not expected:return {"status":"not_available_in_this_run"}
    actual={str(path.relative_to(directory)) for path in directory.rglob("*")
            if path.is_file() and path.name not in ("manifest.json","evaluation.json")}
    if actual!=set(expected):raise AssertionError("artifact checksum file set differs")
    total=0
    for relative,digest in expected.items():
        path=directory/relative
        if not path.resolve().is_relative_to(directory.resolve()):raise AssertionError("artifact path escapes output")
        total+=path.stat().st_size
        if total>max_bytes:raise ValueError("artifact checksum byte budget exceeded")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream,"sha256").hexdigest()!=digest:raise AssertionError("artifact checksum mismatch")
    return {"status":"PASS","files_checked":len(expected),"bytes_checked":total}


def audit(spark, cfg, run, max_metric_rows=200000, gold_samples=24, light_silver=False):
    from pyspark.sql import functions as F, Window
    checks = []
    bronze_result = None
    if "bronze" in run:
        index_source=Path(cfg["paths"]["input"])/"index.csv"
        if index_source.stat().st_size>256*1024**2:
            raise ValueError("independent CSV audit budget exceeded (256 MiB)")
        with index_source.open("rb") as source_stream:
            index_sha256=hashlib.file_digest(source_stream,"sha256").hexdigest()
        source_rows=0
        with index_source.open(newline="",encoding="utf-8-sig") as source_stream:
            reader=csv.reader(source_stream);header=next(reader)
            for row in reader:
                if len(row)!=len(header):raise AssertionError("CSV row width differs from header")
                source_rows+=1
        bronze_table=spark.read.parquet(run["bronze"]["index_path"])
        require(bronze_table.count()==source_rows==run["bronze"]["metrics"]["index_rows"],"Bronze full index count equals independent streaming CSV count",checks)
        require(not ({"summary","playerName","osrReplayUrl"}&set(bronze_table.columns)),"Bronze excludes private free-text fields",checks)
        index_commit=json.loads(Path(run["bronze"]["snapshot_path"]).read_text())
        require(index_commit["source_sha256"]==index_sha256,"Bronze source CSV SHA256 recomputed independently",checks)
        bronze_result={"source_rows":source_rows,"source_bytes":index_source.stat().st_size,"source_sha256":index_sha256,"csv_read_mode":"streaming; bounded to 256 MiB source"}
    silver = run["silver"]
    frames, replays = scoped_silver(spark,silver)
    if frames is None or replays is None:
        raise AssertionError("no published Silver scope")
    checksum_result = checksum_commits(silver)
    count = frames.count()
    successful = replays.where("status='ok'")
    success_count = successful.count()
    sums = successful.agg(F.sum("raw_event_count").alias("raw"),F.sum("cursor_event_count").alias("cursor")).first()
    require(count == (sums["raw"] or 0) == silver["metrics"]["frames_effective"],"Silver raw counts reconcile independently",checks)
    require(success_count == silver["metrics"]["replays_effective"],"Silver successful replay count reconciles",checks)
    require(replays.where("status!='ok'").count() == silver["metrics"]["files_failed"],"Silver failures reconcile",checks)
    require(not frames.groupBy("replay_id","raw_event_index").count().where("count>1").limit(1).count(),"Silver event keys unique",checks)
    require(not successful.groupBy("replay_id").count().where("count>1").limit(1).count(),"Silver source identities unique",checks)
    require(not frames.join(successful.select("replay_id"),"replay_id","left_anti").limit(1).count(),"Silver frame foreign keys resolve",checks)
    ordinals = frames.groupBy("replay_id").agg(F.min("raw_event_index").alias("first"),F.max("raw_event_index").alias("last"),F.count("*").alias("n"))
    require(not ordinals.where("first != 0 OR last != n-1").limit(1).count(),"Silver raw ordinals contiguous",checks)
    if not light_silver:
        clock_window = Window.partitionBy("replay_id").orderBy("raw_event_index").rowsBetween(Window.unboundedPreceding,Window.currentRow)
        timed = frames.withColumn("reference_raw_clock",F.sum(F.when(F.col("frame_kind")!="rng_seed",F.col("dt_raw_ms")).otherwise(0)).over(clock_window))
        require(not timed.where((F.col("frame_kind")!="rng_seed") & ~F.col("t_raw_replay_ms").eqNullSafe(F.col("reference_raw_clock"))).limit(1).count(),"Silver raw clock recomputed in original order",checks)
    require(not frames.where((F.col("frame_kind")=="rng_seed") & F.col("t_raw_replay_ms").isNotNull()).limit(1).count(),"RNG does not advance replay clock",checks)
    require(not frames.where((F.col("frame_kind")!="cursor") & F.col("decoder_event_index").isNotNull()).limit(1).count(),"Special events retain null decoder ordinal",checks)
    require(frames.where("frame_kind='cursor'").count() == (sums["cursor"] or 0),"Cursor count excludes markers and RNG",checks)
    dtype = dict(frames.dtypes)
    require(all(dtype.get(k)==v for k,v in {"raw_event_index":"int","dt_raw_ms":"bigint","t_raw_replay_ms":"bigint","keys_raw":"bigint","x_raw":"double","y_raw":"double","quality_flags":"array<string>"}.items()),"Silver persisted physical types correct",checks)
    # Three original sources, with independent header/LZMA implementation.
    source_audits = []
    for row in successful.orderBy("replay_id").limit(3).toLocalIterator():
        path = Path(cfg["paths"]["input"])/row["source_relative_path"]
        raw = audit_file(path,max_decoded_bytes=cfg["processing"]["max_decoded_bytes"])
        require(raw["source_sha256"]==row["replay_id"] and raw["source_bytes"]==row["source_bytes"],"Source SHA256 and bytes match Silver",checks)
        require(raw["counts"]["payload_records"]==row["raw_event_count"] and raw["mods_raw"]==row["mods_raw"],"Independent raw decoder matches published counts and mods",checks)
        scoped = frames.where(F.col("replay_id")==row["replay_id"])
        keys = {str(key["keys_raw"]):key["count"] for key in scoped.where("frame_kind!='rng_seed'").groupBy("keys_raw").count().toLocalIterator()}
        require(keys==raw["keys_raw_counts"],"Independent raw key-state distribution matches",checks)
        seed = [item["keys_raw"] for item in scoped.where("frame_kind='rng_seed'").select("keys_raw").toLocalIterator()]
        require(seed==([] if raw["rng_seed"] is None else [raw["rng_seed"]]),"Independent RNG value including zero matches",checks)
        source_audits.append({"source_sha256":raw["source_sha256"],"source_bytes":raw["source_bytes"],"raw_events":row["raw_event_count"]})
    result = {"status":"PASS","checks":checks,"bronze":bronze_result,"silver":{"raw_events":count,"cursor_events":int(sums["cursor"] or 0),"successful_replays":success_count,**checksum_result},"source_reference_audits":source_audits}
    if "gold" not in run:
        result["limitations"] = ["Silver-only run; no Gold or model evidence audited.",
            "Light audit omits whole-table cumulative-clock window." if light_silver else "Whole-scope raw cumulative clock checked.",
            "Counts, keys and checksums cover the selected output scope; independent source decoding covers three files only."]
        return result
    gold = run["gold"]
    gold_checksums=checksum_artifacts(gold)
    if gold_checksums["status"]=="PASS":require(True,"Gold checksums independently verified",checks)
    examples = spark.read.parquet(gold["examples_path"])
    splits = spark.read.parquet(gold["splits_path"])
    example_count = examples.count()
    require(example_count==gold["metrics"]["examples"],"Gold persisted count matches manifest",checks)
    require(not examples.groupBy("example_id").count().where("count>1").limit(1).count(),"Gold example keys unique",checks)
    require(not examples.groupBy("replay_id").agg(F.countDistinct("split").alias("n")).where("n>1").limit(1).count(),"No replay crosses evaluation splits",checks)
    require(not examples.join(splits,["replay_id","split"],"left_anti").limit(1).count(),"Gold split equals persisted pre-window assignment",checks)
    require(not examples.join(successful.select("replay_id"),"replay_id","left_anti").limit(1).count(),"Gold replay scope is subset of selected Silver",checks)
    sampled = [row.asDict(recursive=True) for row in examples.orderBy("example_id").limit(gold_samples).toLocalIterator()]
    grouped = defaultdict(list)
    for example in sampled:grouped[example["replay_id"]].append(example)
    audited_examples = 0
    for replay_id, records in grouped.items():
        # Read only ordinal range needed by sampled examples of this replay.
        low = min(item["anchor_raw_event_index"]-2 for item in records)
        high = max(item["label_right_raw_event_index"] for item in records)
        scoped = frames.where((F.col("replay_id")==replay_id)&F.col("raw_event_index").between(low,high))
        frame_map = {row["raw_event_index"]:row.asDict(recursive=True) for row in scoped.toLocalIterator()}
        for example in records:
            validate_example(example,frame_map,gold["config"])
            audited_examples += 1
    result["gold"] = {"examples":example_count,"independently_reconstructed_examples":audited_examples,"feature_tolerance_absolute":1e-8,"artifacts":gold_checksums}
    require(audited_examples==min(example_count,gold_samples),"Gold sample features and labels reconstructed independently",checks)
    evaluation = run.get("evaluation")
    if evaluation is None:return result
    evaluation_checksums=checksum_artifacts(evaluation)
    if evaluation_checksums["status"]=="PASS":require(True,"Saved model and prediction checksums independently verified",checks)
    predictions = spark.read.parquet(evaluation["predictions_path"])
    require(predictions.count()==3*example_count,"All three models have full common observation count",checks)
    models = {row["model"] for row in predictions.select("model").distinct().toLocalIterator()}
    require(models=={"persistence","constant_velocity","linear_regression"},"Exactly three expected models published",checks)
    require(not predictions.groupBy("example_id","model").count().where("count!=1").limit(1).count(),"Model prediction keys unique",checks)
    require(not predictions.groupBy("example_id").agg(F.countDistinct("model").alias("n")).where("n!=3").limit(1).count(),"All model comparison observations identical",checks)
    p = predictions.alias("p"); e = examples.alias("e")
    joined = p.join(e,"example_id")
    mismatches = joined.where((F.col("p.replay_id")!=F.col("e.replay_id"))|(F.col("p.split")!=F.col("e.split"))|(F.col("p.target_x")!=F.col("e.target_x"))|(F.col("p.target_y")!=F.col("e.target_y")))
    require(not mismatches.limit(1).count() and joined.count()==predictions.count(),"Predictions preserve Gold identities, targets and splits",checks)
    expected_x = F.when(F.col("p.model")=="persistence",F.col("e.features")[0]).otherwise(F.col("e.features")[0]+F.col("e.features")[5]*F.col("e.horizon_ms"))
    expected_y = F.when(F.col("p.model")=="persistence",F.col("e.features")[1]).otherwise(F.col("e.features")[1]+F.col("e.features")[6]*F.col("e.horizon_ms"))
    require(not joined.where(F.col("p.model").isin("persistence","constant_velocity")&((F.abs(F.col("p.prediction_x")-expected_x)>1e-8)|(F.abs(F.col("p.prediction_y")-expected_y)>1e-8))).limit(1).count(),"Trivial baseline predictions independently recomputed",checks)
    # Read physical coefficients directly, independent of model Java prediction
    # and its text-file metadata loader (which requires Hadoop LocalFileSystem).
    model_x=spark.read.parquet(str(Path(evaluation["model_x_path"])/"data")).first()
    model_y=spark.read.parquet(str(Path(evaluation["model_y_path"])/"data")).first()
    linear_sample=joined.where(F.col("p.model")=="linear_regression").select("example_id",
        F.col("e.features").alias("features"),F.col("p.prediction_x").alias("prediction_x"),
        F.col("p.prediction_y").alias("prediction_y")).orderBy("example_id").limit(gold_samples)
    linear_checked=0
    for row in linear_sample.toLocalIterator():
        x=float(model_x["intercept"])+math.fsum(float(a)*float(b) for a,b in zip(model_x["coefficients"],row["features"]))
        y=float(model_y["intercept"])+math.fsum(float(a)*float(b) for a,b in zip(model_y["coefficients"],row["features"]))
        if not math.isclose(x,row["prediction_x"],rel_tol=1e-9,abs_tol=1e-7) or not math.isclose(y,row["prediction_y"],rel_tol=1e-9,abs_tol=1e-7):
            raise AssertionError("saved linear model coefficients do not reproduce prediction")
        linear_checked+=1
    require(linear_checked==min(example_count,gold_samples),"Saved linear coefficients independently reproduce bounded prediction sample",checks)
    metric_evidence = []
    mapping = {"mae_x":"mae_x","mae_y":"mae_y","euclidean_mean":"mean_euclidean_error","rmse_spatial":"spatial_rmse"}
    for published in evaluation["metrics"]["rows"]:
        scoped = predictions.where((F.col("model")==published["model"])&(F.col("split")==published["split"]))
        n = scoped.count()
        if n>max_metric_rows:
            raise ValueError("exact metric audit budget exceeded; choose smaller completed run")
        values = [row.asDict() for row in scoped.select("replay_id","target_x","target_y","prediction_x","prediction_y").toLocalIterator()]
        independent = summarize_predictions(values,max_rows=max_metric_rows)
        require(n==published["examples"] and independent["n_replays"]==published["replays"],"Metric sample/replay denominators verified",checks)
        for output_key, reference_key in mapping.items():
            require(math.isclose(published[output_key],independent["micro"][reference_key],rel_tol=1e-9,abs_tol=1e-7),"Independent micro "+output_key+" verified",checks)
            require(math.isclose(published["macro_"+output_key],independent["macro"][reference_key],rel_tol=1e-9,abs_tol=1e-7),"Independent per-replay macro "+output_key+" verified",checks)
        distance_groups = defaultdict(list)
        for value in values:
            distance_groups[value["replay_id"]].append(math.hypot(value["prediction_x"]-value["target_x"],value["prediction_y"]-value["target_y"]))
        def bounds(distances):
            ordered=sorted(distances); n=len(ordered); rank=math.ceil(0.95*n)-1; error=max(1,math.ceil(n/10000))
            return ordered[max(0,rank-error)],ordered[min(n-1,rank+error)]
        low,high=bounds([value for group in distance_groups.values() for value in group])
        require(low-1e-7<=published["p95_euclidean"]<=high+1e-7,"Approximate micro p95 within independently calculated rank bounds",checks)
        macro_bounds=[bounds(values) for values in distance_groups.values()]
        macro_low=sum(item[0] for item in macro_bounds)/len(macro_bounds)
        macro_high=sum(item[1] for item in macro_bounds)/len(macro_bounds)
        require(macro_low-1e-7<=published["macro_p95_euclidean"]<=macro_high+1e-7,"Approximate macro p95 within independent per-replay rank bounds",checks)
        metric_evidence.append({"model":published["model"],"split":published["split"],"n_examples":n,"n_replays":independent["n_replays"],"micro":independent["micro"],"macro":independent["macro"]})
    result["evaluation"]={"artifacts":evaluation_checksums,"independent_metric_groups":metric_evidence,"linear_predictions_recomputed_from_saved_coefficients":linear_checked,"p95_comparison":"Exact nearest-rank reference; Spark approximate value must lie within max(1,ceil(n/10000)) rank envelope.","max_rows_per_model_split":max_metric_rows}
    result["limitations"]=["Spark local on one host; checks do not demonstrate a physical cluster.","Three source files decoded independently; all published Silver counts/keys/clocks checked.",f"Features/labels reconstructed for {audited_examples} deterministic examples, not every Gold row.","No claim of player/map-independent generalization or regression superiority.","Model metrics recomputed from predictions; regressions were not independently refitted."]
    return result


def main():
    import argparse
    from osu_coach.config import load_config
    from osu_coach.runtime import job_lock, make_spark
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",required=True)
    parser.add_argument("--run",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--max-metric-rows",type=int,default=200000)
    parser.add_argument("--gold-samples",type=int,default=24)
    parser.add_argument("--light-silver",action="store_true",help="Omit whole-table cumulative-clock window for larger Silver-only run")
    parser.add_argument("--spark-tmp",type=Path,help="Explicit bounded scratch override, outside original source")
    args=parser.parse_args();cfg=load_config(args.config)
    if args.output.resolve().is_relative_to(Path(cfg["paths"]["input"]).resolve()):parser.error("output must be outside original dataset")
    if not 1<=args.gold_samples<=100 or not 1<=args.max_metric_rows<=1000000:parser.error("explicit bounded audit limits required")
    internal_before=shutil.disk_usage(ROOT).free
    if args.spark_tmp:
        scratch=args.spark_tmp.resolve()
        if scratch.is_relative_to(Path(cfg["paths"]["input"]).resolve()):parser.error("scratch must be outside original dataset")
        cfg["paths"]["tmp"]=str(scratch)
        scratch.mkdir(parents=True,exist_ok=True)
        if shutil.disk_usage(scratch).free<max(3*1024**3,cfg["resources"]["reserve_internal_bytes"]):
            parser.error("insufficient scratch free space for 3 GiB safety reserve")
    with job_lock(cfg):
        spark=make_spark(cfg,threads=1)
        try:
            run_bytes=args.run.read_bytes();run=json.loads(run_bytes)
            report=audit(spark,cfg,run,args.max_metric_rows,args.gold_samples,args.light_silver)
            output_root=Path(cfg["paths"]["output"]).resolve()
            report["run_manifest_locator"]=(str(args.run.resolve().relative_to(output_root))
                if args.run.resolve().is_relative_to(output_root) else args.run.name)
            report["run_manifest_sha256"]=hashlib.sha256(run_bytes).hexdigest()
            report["run_identity"]={"selection":run.get("selection"),"size":run.get("size"),
                "gold_fingerprint":run.get("gold",{}).get("fingerprint"),
                "evaluation_fingerprint":run.get("evaluation",{}).get("fingerprint")}
            report["filesystem_read_mode"]=str(spark.sparkContext._jsc.hadoopConfiguration().get("fs.file.impl"))
            report["integrity_policy"]="Runtime LocalFileSystem CRC verification/writes disabled; independent SHA256 validates published artifacts"
            report["scratch_policy"]={"override_requested":bool(args.spark_tmp),
                "internal_free_bytes_before":internal_before,"internal_free_bytes_after":shutil.disk_usage(ROOT).free,
                "internal_reserve_bytes":max(3*1024**3,cfg["resources"]["reserve_internal_bytes"])}
            args.output.parent.mkdir(parents=True,exist_ok=True)
            args.output.write_text(json.dumps(report,indent=2,allow_nan=False)+"\n")
            print(json.dumps({"status":report["status"],"checks":len(report["checks"]),"output":str(args.output)}))
        finally:spark.stop()


if __name__=="__main__":main()
