#!/usr/bin/env python3
"""Local Spark Data Engine CLI; one locked job, immutable source and snapshots."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'src'))
import argparse
import json
import time
import uuid
from osu_coach.config import load_config, ensure_resources
from osu_coach.runtime import job_lock, make_spark
from osu_coach.storage.commits import atomic_json


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--config',required=True)
    ap.add_argument('--selection',choices=['discovery','first'],default='discovery')
    ap.add_argument('--size',type=int,default=24)
    ap.add_argument('--experiment',default='discovery24')
    ap.add_argument('--threads',type=int,choices=[1,2,3,4],default=2)
    ap.add_argument('--silver-only',action='store_true')
    args=ap.parse_args();cfg=load_config(args.config)
    cfg['spark']['partitions']=args.threads
    started=time.perf_counter(); before=ensure_resources(cfg)
    with job_lock(cfg):
        spark=make_spark(cfg,args.threads)
        try:
            from osu_coach.ingestion.engine import ingest_bronze,process_silver
            bronze=ingest_bronze(spark,cfg)
            silver=process_silver(spark,cfg,selection=args.selection,sample_size=args.size)
            result={'schema_version':'1.0.0','mode':'local Spark, not a physical cluster',
                'spark_version':spark.version,'threads':args.threads,'selection':args.selection,'size':args.size,
                'bronze':bronze,'silver':silver,'resources_before':before}
            if not args.silver_only:
                from osu_coach.features.engine import build_gold
                from osu_coach.baseline.engine import evaluate_models
                from osu_coach.analysis.report import create_report
                gold=build_gold(spark,cfg,silver,args.experiment)
                evaluation=evaluate_models(spark,cfg,gold)
                result.update(gold=gold,evaluation=evaluation,visualization=create_report(spark,cfg,evaluation))
            result['resources_after']=ensure_resources(cfg)
            result['elapsed_seconds']=time.perf_counter()-started
            destination=Path(cfg['paths']['reports'])/'runs'/f'{args.experiment}-{uuid.uuid4().hex[:8]}.json'
            atomic_json(destination,result)
            atomic_json(Path(cfg['paths']['control'])/'latest_run.json',result)
            print(json.dumps({'report':str(destination),'elapsed_seconds':result['elapsed_seconds'],
                'silver':silver['metrics'],'evaluation':result.get('evaluation',{}).get('metrics_path')},indent=2))
        finally:spark.stop()

if __name__=='__main__':main()
