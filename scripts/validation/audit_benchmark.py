#!/usr/bin/env python3
"""Audit a completed benchmark matrix without starting Spark.

Read manifests/counters independently; optionally stream published Parquet bytes
through SHA-256. xxhash64 summaries are compared as declared noncryptographic
partial logical checks, never treated as cryptographic row equality proofs.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re


def require(condition, description):
    if not condition:raise AssertionError(description)


def read_owned(path, root):
    path=Path(path).resolve()
    require(path.is_relative_to(Path(root).resolve()),"manifest path escapes trial output")
    return json.loads(path.read_text())


def audit(path, expected_sizes=(24,100,1000), expected_threads=(1,2,4),
          verify_parquet=False, max_checksum_bytes=2*1024**3):
    raw=Path(path).read_bytes();report=json.loads(raw)
    root=Path(report["output_root"]).resolve()
    repetitions=report["repetitions"]
    require(isinstance(repetitions,int) and 1<=repetitions<=3,"invalid repetition count")
    planned={(n,p,r) for n in expected_sizes for p in expected_threads for r in range(repetitions)}
    rows=report["runs"]
    actual=[(row["size"],row["threads"],row["repetition"]) for row in rows]
    require(len(set(actual))==len(actual),"duplicate benchmark cell")
    require(set(actual)==planned,"benchmark matrix incomplete or has unexpected cells")
    source_reference={};logical_reference={};by_size={};cells=[]
    checksum_bytes=checksum_files=0
    for row in rows:
        size,threads,rep=row["size"],row["threads"],row["repetition"]
        snapshot_path=(root/row["snapshot"]).resolve()
        require(snapshot_path.is_relative_to(root),"snapshot escapes benchmark output")
        snapshot=read_owned(snapshot_path,root)
        trial=snapshot_path.parent.parent.parent
        metrics=snapshot["metrics"]
        require(metrics["files_attempted"]==size,"fresh trial did not attempt every source")
        require(metrics["files_reused"]==0,"fresh benchmark reused source commits")
        require(row["files_succeeded"]==metrics["files_succeeded"]==metrics["replays_effective"]==size,"success count mismatch")
        require(row["files_failed"]==metrics["files_failed"]==0,"unexpected source failures")
        require(row["frames"]==metrics["frames_effective"]==metrics["frames_new"],"raw frame count mismatch")
        require(math.isfinite(row["elapsed_seconds"]) and row["elapsed_seconds"]>0,"invalid timing")
        require(math.isclose(row["frames_per_second"],row["frames"]/row["elapsed_seconds"],rel_tol=1e-10),"frame throughput denominator mismatch")
        require(math.isclose(row["replays_per_second"],size/row["elapsed_seconds"],rel_tol=1e-10),"replay throughput denominator mismatch")
        selection=read_owned(snapshot["selection_path"],trial)
        items=selection["items"]
        require(len(items)==size and sorted(item["row_index"] for item in items)==list(range(size)),"selection is not first N source rows")
        require(all(re.fullmatch("[0-9a-f]{64}",item["source_sha256"] or "") for item in items),"missing source SHA256 declaration")
        identity=[{key:item[key] for key in ("row_index","relative_path","source_sha256","source_bytes","mods_index","index_replay_hash","index_beatmap_hash")} for item in sorted(items,key=lambda item:item["row_index"])]
        if size in source_reference:require(identity==source_reference[size],"different input source identities across parallelism")
        else:source_reference[size]=identity
        source_bytes=sum(item["source_bytes"] for item in items)
        require(source_bytes==row["input_bytes"]==row["source_verification_bytes"]==metrics["osr_bytes_processed"]==metrics["source_verification_bytes"],"input byte accounting mismatch")
        summary=row["logical_summary"]
        require(summary["frames"]==row["frames"] and summary["replays"]==size,"logical summary count mismatch")
        require(isinstance(summary["row_hash_sum"],str) and re.fullmatch(r"-?\d+",summary["row_hash_sum"]) is not None,"row checksum must be signed decimal xxhash sum")
        if size in logical_reference:require(summary==logical_reference[size],"logical summaries differ across parallelism")
        else:logical_reference[size]=summary
        raw_count=cursor_count=source_result_bytes=parquet_bytes=trial_files=0
        for name in snapshot["batch_commits"]:
            commit_path=Path(name).resolve()
            commit=read_owned(commit_path,trial)
            source_results=commit["source_results"]
            require(all(item["status"]=="ok" for item in source_results),"commit contains failed source")
            raw_count+=sum(item["raw_event_count"] for item in source_results)
            cursor_count+=sum(item["cursor_event_count"] for item in source_results)
            source_result_bytes+=sum(item["source_bytes"] for item in source_results)
            expected=commit["parquet_sha256"]
            actual_paths={str(p.relative_to(commit_path.parent)) for p in commit_path.parent.rglob("*.parquet")}
            require(actual_paths==set(expected),"physical Parquet file set differs from commit")
            for relative,expected_hash in expected.items():
                artifact=(commit_path.parent/relative).resolve()
                require(artifact.is_relative_to(commit_path.parent),"checksum path escapes commit")
                require(re.fullmatch("[0-9a-f]{64}",expected_hash) is not None,"invalid SHA256 declaration")
                size_bytes=artifact.stat().st_size
                parquet_bytes+=size_bytes;trial_files+=1
                if verify_parquet:
                    checksum_bytes+=size_bytes
                    require(checksum_bytes<=max_checksum_bytes,"Parquet checksum audit budget exceeded")
                    with artifact.open("rb") as stream:
                        require(hashlib.file_digest(stream,"sha256").hexdigest()==expected_hash,"independent physical SHA256 mismatch")
                    checksum_files+=1
        require(raw_count==row["frames"] and cursor_count==metrics["cursor_frames_effective"],"source result event counters do not reconcile")
        require(source_result_bytes==source_bytes,"source result byte counters do not reconcile")
        require(parquet_bytes==row["parquet_bytes"]==metrics["output_parquet_bytes"],"actual Parquet sizes differ from recorded sizes")
        require(row["peak_process_tree_rss_bytes"]>0 and row["minimum_external_free_bytes"]>0,"resource observations missing")
        require(row["minimum_external_free_bytes"]>=3*1024**3,"internal trial filesystem fell below 3 GiB reserve")
        cells.append({"size":size,"threads":threads,"repetition":rep,"status":"PASS",
            "files_attempted":size,"files_reused":metrics["files_reused"],"files_failed":row["files_failed"],
            "raw_events":raw_count,"cursor_events":cursor_count,"input_bytes":source_bytes,
            "parquet_files":trial_files,"parquet_bytes":parquet_bytes,"elapsed_seconds":row["elapsed_seconds"],
            "replays_per_second":row["replays_per_second"],"frames_per_second":row["frames_per_second"],
            "peak_process_tree_rss_bytes":row["peak_process_tree_rss_bytes"],
            "minimum_trial_filesystem_free_bytes":row["minimum_external_free_bytes"]})
        by_size.setdefault(size,[]).append(row)
    ordered_sizes=sorted(source_reference)
    for smaller,larger in zip(ordered_sizes,ordered_sizes[1:]):
        require(source_reference[smaller]==source_reference[larger][:smaller],"source selections are not nested prefixes")
    speedups=[]
    for size,measurements in sorted(by_size.items()):
        base=next(item for item in measurements if item["threads"]==min(expected_threads) and item["repetition"]==0)
        for item in sorted(measurements,key=lambda item:(item["threads"],item["repetition"])):
            speedup=base["elapsed_seconds"]/item["elapsed_seconds"]
            speedups.append({"size":size,"threads":item["threads"],"repetition":item["repetition"],
                "observed_speedup_vs_min_threads_rep0":speedup,
                "observed_parallel_efficiency":speedup/(item["threads"]/min(expected_threads))})
    return {"status":"PASS","schema_version":"benchmark_audit_v1",
        "benchmark_locator":Path(path).name,"benchmark_json_sha256":hashlib.sha256(raw).hexdigest(),
        "suite_id":report["suite_id"],"cells_expected":len(planned),"cells_verified":len(cells),
        "sizes":list(expected_sizes),"threads":list(expected_threads),"repetitions":repetitions,
        "cells":cells,"speedups":speedups,
        "same_recorded_source_identities_across_parallelism":True,"same_logical_summaries_across_parallelism":True,
        "nested_source_prefixes_verified":True,
        "physical_checksum_audit":{"enabled":verify_parquet,"algorithm":"SHA256 of Parquet bytes",
            "files_verified":checksum_files,"bytes_verified":checksum_bytes,"byte_budget":max_checksum_bytes},
        "selection_fingerprints":{str(size):hashlib.sha256(json.dumps(items,sort_keys=True).encode()).hexdigest() for size,items in source_reference.items()},
        "logical_summaries":{str(size):value for size,value in logical_reference.items()},
        "limitations":["One repetition per cell: descriptive times/speedups, no variance or confidence intervals." if repetitions==1 else "OS source cache was not controlled.",
            "Source OS cache is uncontrolled and likely warm; trial order/JIT may influence results.",
            "Local Spark only; threads and output partitions vary together, not a physical cluster scalability claim.",
            "This matrix writes outputs and Spark scratch to internal storage; production layers were external. Timing is not a benchmark of the external production device.",
            "Peak process-tree RSS sums processes, can double-count shared pages, samples every 0.5 seconds and includes logical comparison after the timed Silver stage.",
            "minimum_external_free_bytes in source JSON actually measures the trial filesystem (internal here), not external-drive free space.",
            "input_bytes are unique successful source bytes; they do not represent all physical I/O. Source bytes are also read for verification.",
            "Input sameness uses recorded SHA256 source identities; original OSR files are not rehashed by this metadata audit.",
            "xxhash64 decimal sums cover eight selected frame fields. Equality is a partial noncryptographic consistency check, not SHA256 and not a proof that every logical field is identical.",
            "Physical SHA256 validates each published artifact independently; different partitioning/compression may legitimately change Parquet sizes and bytes.",
            "dt_sum includes raw RNG sentinel deltas and is only a consistency statistic, not replay duration."]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--verify-parquet-checksums",action="store_true")
    args=parser.parse_args()
    allowed_output=Path(__file__).resolve().parents[2]/"docs/validation"
    if not args.output.resolve().is_relative_to(allowed_output):
        parser.error("audit output must be within repository docs/validation")
    result=audit(args.benchmark,verify_parquet=args.verify_parquet_checksums)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,indent=2,allow_nan=False)+"\n")
    print(json.dumps({"status":result["status"],"cells_verified":result["cells_verified"],"physical_checksums":result["physical_checksum_audit"]}))


if __name__=="__main__":main()
