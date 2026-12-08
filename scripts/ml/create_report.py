#!/usr/bin/env python3
"""Generate bounded PNG reports from confirmed Spark artifacts."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'src'))
from osu_coach.config import load_config
from osu_coach.runtime import job_lock,make_spark
from osu_coach.analysis.report import create_report

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--config',required=True);parser.add_argument('--evaluation',required=True)
    args=parser.parse_args();cfg=load_config(args.config)
    with job_lock(cfg):
        spark=make_spark(cfg)
        try:print(json.dumps(create_report(spark,cfg,json.loads(Path(args.evaluation).read_text())),indent=2))
        finally:spark.stop()
