#!/usr/bin/env python3
"""Benchmark fresh Silver computation, fixed inputs and local worker counts.

Source OS cache is uncontrolled/warm. New output directories prevent commit reuse.
A single process/session at a time, without collecting frames to the driver.
"""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
import argparse
import copy
import json
import shutil
import threading
import time
import uuid
import psutil
from osu_coach.config import load_config,LAYERS
from osu_coach.runtime import job_lock,make_spark
from osu_coach.storage.commits import atomic_json


def logical_summary(spark,silver):
    from pyspark.sql import functions as F
    from osu_coach.ingestion.engine import read_silver
    frames,replays=read_silver(spark,silver)
    fields=['replay_id','raw_event_index','dt_raw_ms','t_raw_replay_ms','x_raw','y_raw','keys_raw','frame_kind']
    result=frames.agg(F.count('*').alias('frames'),
        F.sum(F.xxhash64(*fields).cast('decimal(38,0)')).alias('row_hash_sum'),
        F.sum('dt_raw_ms').alias('dt_sum')).first().asDict()
    result['row_hash_sum']=str(result['row_hash_sum'])
    result['replays']=replays.filter("status='ok'").count()
    return result


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--config',required=True)
    ap.add_argument('--sizes',nargs='+',type=int,default=[24,100,1000])
    ap.add_argument('--threads',nargs='+',type=int,default=[1,2,4])
    ap.add_argument('--repetitions',type=int,default=1)
    args=ap.parse_args();cfg=load_config(args.config)
    if min(args.sizes)<1 or max(args.sizes)>1000 or any(t not in (1,2,4) for t in args.threads) or not 1<=args.repetitions<=3:
        ap.error('Initial benchmark budgets: sizes<=1000, threads1/2/4, repetitions1..3')
    from osu_coach.ingestion.engine import process_silver
    suite_id='silver-'+uuid.uuid4().hex[:10]
    suite=Path(cfg['paths']['benchmarks'])/suite_id;suite.mkdir(parents=True)
    report_path=Path(cfg['paths']['benchmarks'])/(suite_id+'.json')
    runs=[];reference={}
    with job_lock(cfg):
        for threads in args.threads:
            spark=make_spark(cfg,threads)
            try:
                for size in args.sizes:
                    for rep in range(args.repetitions):
                        trial=copy.deepcopy(cfg);root=suite/f'n{size}-p{threads}-r{rep}'
                        root.mkdir()
                        trial['paths']['output']=str(root)
                        for layer in LAYERS:
                            trial['paths'][layer]=str(root/layer);Path(trial['paths'][layer]).mkdir()
                        trial['spark']['partitions']=threads
                        parent=psutil.Process();peak=[0];min_free=[shutil.disk_usage(root).free];stop=threading.Event()
                        def monitor():
                            while not stop.is_set():
                                try:
                                    peak[0]=max(peak[0],sum(p.memory_info().rss for p in [parent]+parent.children(recursive=True) if p.is_running()))
                                    min_free[0]=min(min_free[0],shutil.disk_usage(root).free)
                                except (psutil.NoSuchProcess,psutil.AccessDenied):pass
                                stop.wait(.5)
                        watcher=threading.Thread(target=monitor,daemon=True);watcher.start()
                        started=time.perf_counter()
                        try:
                            silver=process_silver(spark,trial,selection='first',sample_size=size)
                            elapsed=time.perf_counter()-started
                            fingerprint=logical_summary(spark,silver)
                        finally:stop.set();watcher.join(timeout=2)
                        if size in reference and fingerprint!=reference[size]:raise RuntimeError('Different logical results between worker counts')
                        reference[size]=fingerprint
                        metrics=silver['metrics']
                        if metrics['files_attempted']!=size or metrics['files_reused']!=0:raise RuntimeError('Benchmark must decode all selected files')
                        row=dict(size=size,threads=threads,repetition=rep,elapsed_seconds=elapsed,
                            frames=metrics['frames_effective'],files_succeeded=metrics['files_succeeded'],files_failed=metrics['files_failed'],
                            input_bytes=metrics['osr_bytes_processed'],source_verification_bytes=metrics['source_verification_bytes'],
                            parquet_bytes=metrics['output_parquet_bytes'],replays_per_second=size/elapsed,
                            frames_per_second=metrics['frames_effective']/elapsed,peak_process_tree_rss_bytes=peak[0],
                            minimum_external_free_bytes=min_free[0],logical_summary=fingerprint,
                            snapshot=str(Path(silver['snapshot_path']).relative_to(Path(cfg['paths']['output']))),
                            cache_policy='Fresh output/commits; source OS cache uncontrolled and likely warm',
                            timing_scope='Silver selection/hash + decoding + validation + Parquet publication; excludes session startup and final logical comparison')
                        runs.append(row)
                        atomic_json(report_path,dict(schema_version='1.0.0',suite_id=suite_id,runs=runs,
                            output_root=cfg['paths']['output'],spark_scratch=cfg['paths']['tmp'],
                            repetitions=args.repetitions,source_selection='First N rows of immutable index, not population-random',
                            equivalence='Same counts and order-independent xxhash64 decimal sum, not a cryptographic proof of all rows',
                            limitations=['Local Spark only; no physical distributed cluster.','One repetition per cell does not estimate variance.' if args.repetitions==1 else 'Repeated same source inputs; OS cache not cleared.']))
                        print(json.dumps(row),flush=True)
            finally:spark.stop()
    print(json.dumps({'benchmark_report':str(report_path),'runs':len(runs)}))

if __name__=='__main__':main()
