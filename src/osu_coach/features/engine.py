"""Causal replay windows; Spark orchestrates bounded per-replay Python transforms."""
from __future__ import annotations
import bisect
import hashlib
import heapq
import json
import math
import os
import uuid
from pathlib import Path
from typing import Any

FEATURE_NAMES = ['x_t','y_t','dx_last','dy_last','dt_last_ms','vx_last','vy_last',
                 'dx_prev','dy_prev','dt_prev_ms','vx_prev','vy_prev',
                 'm1_down','m2_down','k1_down','k2_down','smoke_down']
POLICY_VERSION = 'causal-irregular-v1'


def artifact_checksums(directory: Path) -> dict[str, str]:
    """Hash physical artifacts in streaming chunks before publishing a manifest."""
    result = {}
    for path in sorted(directory.rglob('*')):
        if path.is_file() and path.name not in ('manifest.json','evaluation.json'):
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for chunk in iter(lambda: stream.read(1024*1024), b''):
                    digest.update(chunk)
            result[str(path.relative_to(directory))] = digest.hexdigest()
    return result


def artifacts_valid(directory: Path, expected: dict) -> bool:
    return bool(expected) and artifact_checksums(directory) == expected


def stable_split(replay_id: str, seed: str) -> str:
    """Stable replay-only split; does not promise player/map generalization."""
    bucket = int(hashlib.sha256(f'{seed}:{replay_id}'.encode()).hexdigest(), 16) % 100
    return 'train' if bucket < 70 else 'validation' if bucket < 85 else 'test'


def replay_examples(replay_id: str, events: Any, ml: dict) -> tuple[list[dict], dict]:
    """Use only prefix features and strictly future label brackets, in raw order.

    At most one replay is materialized in a worker. The retained example heap is
    bounded; labels use the current segment only and never extrapolate.
    """
    events = sorted((dict(e.asDict()) if hasattr(e, 'asDict') else dict(e) for e in events),
                    key=lambda e: e['raw_event_index'])
    horizon = int(ml.get('horizon_ms', 32)); history = int(ml.get('history_ms', 100))
    max_gap = int(ml.get('max_gap_ms', 100)); label_gap = int(ml.get('label_gap_ms', 50))
    cap = int(ml.get('max_examples_per_replay', 1000)); seed = str(ml['seed'])
    if min(horizon, history, max_gap, label_gap, cap) <= 0:
        raise ValueError('ML temporal limits and example cap must be positive')
    stats = dict(raw_events=len(events), cursor_candidates=0, excluded_special=0,
                 excluded_nonfinite=0, excluded_nonpositive_dt=0, excluded_gap=0,
                 excluded_history=0, excluded_target=0, eligible_before_cap=0,
                 exact_labels_before_cap=0, interpolated_labels_before_cap=0)
    segments: list[list[dict]] = []; segment: list[dict] = []
    for e in events:
        if e['frame_kind'] != 'cursor':
            stats['excluded_special'] += 1
            if segment: segments.append(segment); segment=[]
            continue
        stats['cursor_candidates'] += 1
        finite = all(e.get(k) is not None and math.isfinite(float(e[k]))
                     for k in ['x_raw','y_raw','t_raw_replay_ms'])
        reason = ('excluded_nonfinite' if not finite else
                  'excluded_nonpositive_dt' if e['dt_raw_ms'] <= 0 else
                  'excluded_gap' if e['dt_raw_ms'] > max_gap else None)
        if reason:
            stats[reason] += 1
            if segment: segments.append(segment); segment=[]
            continue
        if segment and e['t_raw_replay_ms'] <= segment[-1]['t_raw_replay_ms']:
            stats['excluded_nonpositive_dt'] += 1
            segments.append(segment); segment=[]
            continue
        segment.append(e)
    if segment: segments.append(segment)
    heap: list[tuple[int,str,dict]]=[]
    for segment in segments:
        times=[e['t_raw_replay_ms'] for e in segment]
        sid=hashlib.sha256(f'{replay_id}:{POLICY_VERSION}:{segment[0]["raw_event_index"]}'.encode()).hexdigest()
        for i,e in enumerate(segment):
            if i < 2 or times[i]-times[i-2] > history:
                stats['excluded_history'] += 1; continue
            u=times[i]+horizon; right=bisect.bisect_left(times,u,i+1)
            if right >= len(segment): stats['excluded_target']+=1; continue
            if times[right] == u:
                left=right; weight=0.0; exact=True
            else:
                left=right-1; exact=False
                if left <= i or times[right]-times[left] > label_gap:
                    stats['excluded_target']+=1; continue
                weight=(u-times[left])/(times[right]-times[left])
            a,b=segment[i-2],segment[i-1]
            dt=e['t_raw_replay_ms']-b['t_raw_replay_ms']; prev_dt=b['t_raw_replay_ms']-a['t_raw_replay_ms']
            dx=e['x_raw']-b['x_raw']; dy=e['y_raw']-b['y_raw']
            pdx=b['x_raw']-a['x_raw']; pdy=b['y_raw']-a['y_raw']
            keys=int(e['keys_raw'] or 0)
            vector=[e['x_raw'],e['y_raw'],dx,dy,dt,dx/dt,dy/dt,pdx,pdy,prev_dt,pdx/prev_dt,pdy/prev_dt]
            vector.extend(float(bool(keys & bit)) for bit in [1,2,4,8,16])
            identity=f'{replay_id}:{e["raw_event_index"]}:{POLICY_VERSION}:{horizon}:{history}:{max_gap}:{label_gap}'
            eid=hashlib.sha256(identity.encode()).hexdigest()
            l,r=segment[left],segment[right]
            example=dict(schema_version='1.0.0',example_id=eid,replay_id=replay_id,segment_id=sid,
                anchor_raw_event_index=int(e['raw_event_index']),t_anchor_ms=int(times[i]),
                horizon_ms=horizon,history_spec_version=POLICY_VERSION,label_policy_version=POLICY_VERSION,
                split=stable_split(replay_id,seed),features=[float(v) for v in vector],
                target_x=float(l['x_raw']+weight*(r['x_raw']-l['x_raw'])),
                target_y=float(l['y_raw']+weight*(r['y_raw']-l['y_raw'])),target_time_ms=int(u),
                label_left_raw_event_index=int(l['raw_event_index']),
                label_right_raw_event_index=int(r['raw_event_index']),label_weight_right=float(weight),
                label_kind='exact' if exact else 'interpolated')
            stats['eligible_before_cap']+=1
            stats['exact_labels_before_cap' if exact else 'interpolated_labels_before_cap']+=1
            rank=int(hashlib.sha256(f'{seed}:{eid}'.encode()).hexdigest(),16)
            entry=(-rank,eid,example)
            if len(heap)<cap: heapq.heappush(heap,entry)
            elif rank < -heap[0][0]: heapq.heapreplace(heap,entry)
    examples=sorted((item[2] for item in heap),key=lambda e:e['anchor_raw_event_index'])
    stats['selected_examples']=len(examples); stats['excluded_cap']=stats['eligible_before_cap']-len(examples)
    stats['selected_exact_labels']=sum(e['label_kind']=='exact' for e in examples)
    stats['selected_interpolated_labels']=len(examples)-stats['selected_exact_labels']
    return examples, stats


def example_schema():
    from pyspark.sql.types import StructType,StructField,StringType,LongType,DoubleType,ArrayType
    strings={'schema_version','example_id','replay_id','segment_id','history_spec_version','label_policy_version','split','label_kind'}
    longs={'anchor_raw_event_index','t_anchor_ms','horizon_ms','target_time_ms',
           'label_left_raw_event_index','label_right_raw_event_index'}
    fields=['schema_version','example_id','replay_id','segment_id','anchor_raw_event_index','t_anchor_ms','horizon_ms',
            'history_spec_version','label_policy_version','split','features','target_x','target_y',
            'target_time_ms','label_left_raw_event_index','label_right_raw_event_index','label_weight_right','label_kind']
    return StructType([StructField(k,ArrayType(DoubleType(),False) if k=='features' else
                  StringType() if k in strings else LongType() if k in longs else DoubleType(),False) for k in fields])


def build_gold(spark, cfg: dict, silver: dict, experiment_name: str) -> dict:
    """Persist split first, then causal Gold and reconciled bounded aggregates."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType,StructField,StringType
    if Path(experiment_name).name != experiment_name or experiment_name in ('','.','..'):
        raise ValueError('experiment_name must be a single safe path component')
    inputs=sorted(str(x) for x in silver['frames_paths'])
    selected_ids=sorted(silver.get('selected_replay_ids',[]))
    scope_assignments=sorted((dict(frames_path=p['frames_path'],replays_path=p['replays_path'],
        replay_ids=sorted(p['replay_ids']),relative_paths=sorted(p['relative_paths']))
        for p in silver['batch_selections']),key=lambda p:p['frames_path'])
    semantic=dict(ml=cfg['ml'],inputs=inputs,selected_replay_ids=selected_ids,
                  batch_selections=scope_assignments,policy=POLICY_VERSION)
    fingerprint=hashlib.sha256(json.dumps(semantic,sort_keys=True).encode()).hexdigest()
    output=Path(cfg['paths']['gold'])/experiment_name/fingerprint[:16]
    manifest=output/'manifest.json'
    if manifest.exists():
        saved=json.loads(manifest.read_text())
        if all(Path(saved[k]).exists() for k in ['examples_path','splits_path']) and artifacts_valid(output,saved.get('artifact_checksums',{})):
            return saved
        raise RuntimeError('Gold manifest references missing output; rebuild with new experiment name')
    staging=output.parent/f'.{output.name}.staging-{uuid.uuid4().hex}'; staging.mkdir(parents=True)
    from osu_coach.ingestion.engine import read_silver
    frames, _replays = read_silver(spark, silver)
    if frames.groupBy('replay_id','raw_event_index').count().filter(F.col('count')>1).limit(1).count():
        raise RuntimeError('Duplicate Silver frame keys in selected snapshot')
    ids=frames.select('replay_id').distinct().rdd.map(lambda r:(r[0],stable_split(r[0],cfg['ml']['seed'])))
    splits=spark.createDataFrame(ids,StructType([StructField('replay_id',StringType(),False),StructField('split',StringType(),False)]))
    splits=splits.withColumn('split_policy_version',F.lit('sha256-replay-only-70-15-15-v1'))
    splits.write.mode('error').parquet(str(staging/'splits'))
    # Reading the persisted split proves windows consume the frozen assignment.
    persisted_splits=spark.read.parquet(str(staging/'splits'))
    replay_count=persisted_splits.count()
    ml=dict(cfg['ml']); partitions=int(cfg['spark'].get('partitions',2))
    grouped=frames.rdd.map(lambda r:(r.replay_id,r)).groupByKey(numPartitions=partitions)
    results=grouped.map(lambda kv: replay_examples(kv[0],kv[1],ml)).persist()
    try:
        aggregate=results.map(lambda x:x[1]).fold({},lambda a,b:{k:a.get(k,0)+b.get(k,0) for k in set(a)|set(b)})
        examples=spark.createDataFrame(results.flatMap(lambda x:x[0]),example_schema()).drop('split').join(persisted_splits,'replay_id')
        examples.write.mode('error').parquet(str(staging/'examples'))
        readback=spark.read.parquet(str(staging/'examples'))
        counts={r['split']:r['count'] for r in readback.groupBy('split').count().collect()}
        total=readback.count()
        if total!=aggregate.get('selected_examples',0):raise RuntimeError('Gold count reconciliation failed')
        if readback.select('example_id').distinct().count()!=total:raise RuntimeError('duplicate example_id')
        aggregate['replays']=replay_count
        coverage=dict(aggregate,selected_fraction_of_cursor_candidates=total/max(1,aggregate.get('cursor_candidates',0)))
        result=dict(schema_version='1.0.0',fingerprint=fingerprint,output_path=str(output),
            examples_path=str(output/'examples'),splits_path=str(output/'splits'),coverage=coverage,
            metrics=dict(examples=total,split_counts=counts),feature_names=FEATURE_NAMES,
            silver_scope=dict(silver),scope_metadata_version='2-additive-full-silver',
            split_policy='sha256-replay-only-70-15-15',config=ml)
        result['artifact_checksums']=artifact_checksums(staging)
        (staging/'manifest.json').write_text(json.dumps(result,indent=2,sort_keys=True))
        output.parent.mkdir(parents=True,exist_ok=True); os.rename(staging,output)
        return result
    finally:results.unpersist()
