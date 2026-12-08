"""Bounded Spark summaries and publication-ready local PNGs, without raw exports."""
from __future__ import annotations
import json
import math
from pathlib import Path


def create_report(spark, cfg: dict, evaluation: dict) -> dict:
    """Read Spark artifacts; collect only aggregate bins and one bounded trajectory."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from pyspark.sql import functions as F,Window
    output=Path(cfg['paths']['reports'])/evaluation['fingerprint'][:16]
    output.mkdir(parents=True,exist_ok=True)
    gold=evaluation['gold_manifest']; examples=spark.read.parquet(gold['examples_path'])
    paths=[]
    def save(name):
        path=output/f'{name}.png';plt.tight_layout();plt.savefig(path,dpi=150);plt.close();paths.append(str(path))
    def hist(df,column,width,title,xlabel,name,max_bins=150):
        bins=(df.filter(F.col(column).isNotNull()&~F.isnan(column))
              .withColumn('bin',F.floor(F.col(column)/width)*width)
              .groupBy('bin').count().orderBy(F.desc('count')).limit(max_bins).collect())
        bins=sorted(bins,key=lambda r:r['bin']);plt.figure(figsize=(8,4))
        plt.bar([r['bin'] for r in bins],[r['count'] for r in bins],width=width*.9)
        plt.title(title+' (up to 150 most frequent bins)');plt.xlabel(xlabel);plt.ylabel('Count');save(name)
    silver_stats={}
    if 'silver_scope' in gold:
        from osu_coach.ingestion.engine import read_silver
        frames,_=read_silver(spark,gold['silver_scope'])
        cursor=frames.filter(F.col('frame_kind')=='cursor')
        hist(cursor.select(F.col('dt_raw_ms').cast('double').alias('dt_raw_ms')),'dt_raw_ms',1,
             'Raw cursor intervals (including anomalies)','Recorded replay milliseconds','raw_intervals')
        silver_stats=cursor.agg(F.count('*').alias('cursor_frames'),F.min('dt_raw_ms').alias('min_dt'),
            F.max('dt_raw_ms').alias('max_dt'),F.sum((F.col('dt_raw_ms')<=0).cast('long')).alias('nonpositive_dt')).first().asDict()
    features=examples.select(F.col('features')[4].alias('dt_ms'),
        F.sqrt(F.col('features')[2]**2+F.col('features')[3]**2).alias('displacement'),
        F.sqrt(F.col('features')[5]**2+F.col('features')[6]**2).alias('speed'))
    hist(features,'dt_ms',1,'Positive intervals in selected Gold history','Recorded replay milliseconds','intervals')
    hist(features,'speed',.1,'Causal speed in selected Gold','Coordinate units / ms','speed')
    hist(features,'displacement',2,'Causal displacement in selected Gold','Coordinate units','displacement')
    coverage=gold['coverage']; keys=[k for k in coverage if k.startswith('excluded_')]
    plt.figure(figsize=(10,5));plt.barh(keys,[coverage[k] for k in keys]);plt.xlabel('Events / anchors');plt.title('Exclusion counts (cap separate from eligibility)');save('quality')
    rid=examples.select('replay_id').orderBy('replay_id').limit(1).collect()
    if rid:
        trajectory=(examples.filter(F.col('replay_id')==rid[0][0]).orderBy('anchor_raw_event_index')
            .select(F.col('features')[0].alias('x'),F.col('features')[1].alias('y'),'target_x','target_y').limit(1000).collect())
        plt.figure(figsize=(7,5));plt.plot([r.x for r in trajectory],[r.y for r in trajectory],'.',markersize=2,label='Selected causal anchors')
        plt.plot([r.target_x for r in trajectory],[r.target_y for r in trajectory],'.',markersize=2,label='32 ms reference targets')
        plt.gca().invert_yaxis();plt.xlabel('Replay x units');plt.ylabel('Replay y units');plt.title('Bounded trajectory; gaps are not connected');plt.legend();save('trajectory')
    metrics=evaluation['metrics']['rows']
    plt.figure(figsize=(9,4))
    labels=[r['model']+' / '+r['split'] for r in metrics if r['split']!='train']
    vals=[r['euclidean_mean'] for r in metrics if r['split']!='train']
    plt.barh(labels,vals);plt.xlabel('Mean Euclidean error (coordinate units)');plt.title('Same observations, retained splits');save('models')
    # Real Silver input/output volumes come from orchestration manifests, not projection.
    benchmark_records=[]
    for path in sorted(Path(cfg['paths']['benchmarks']).glob('*.json'))[:100]:
        try:
            value=json.loads(path.read_text())
            if isinstance(value,list):benchmark_records.extend(value)
            elif isinstance(value,dict):benchmark_records.extend(value.get('runs',[value]))
        except (OSError,ValueError):continue
    timings=[r for r in benchmark_records if isinstance(r,dict) and isinstance(r.get('elapsed_seconds'),(int,float))]
    if timings:
        plt.figure(figsize=(8,4));plt.bar(range(len(timings)),[r['elapsed_seconds'] for r in timings]);plt.xlabel('Benchmark run (manifest order)');plt.ylabel('Elapsed seconds');plt.title('Measured benchmark durations');save('benchmarks')
    # Coverage denominators are actual inventory counts; never label samples as corpus.
    count=int(gold['coverage']['replays'])
    inventory_path=Path(cfg.get('reporting',{}).get('corpus_inventory',
        str(Path(__file__).resolve().parents[3]/'docs/data/discovery_inventory.json')))
    corpus=None
    if inventory_path.exists():
        corpus=int(json.loads(inventory_path.read_text())['inventory']['replays/osr']['files'])
        plt.figure(figsize=(7,4));plt.bar(['Gold replays','Corpus OSR inventory'],[count,corpus]);plt.yscale('log');plt.ylabel('Replays, logarithmic scale');plt.title(f'Gold coverage: {count}/{corpus} ({100*count/corpus:.4f}%)');save('corpus_coverage')
    volume=[]
    sm=gold.get('silver_scope',{}).get('metrics',{})
    if sm:
        plt.figure(figsize=(8,4));plt.bar(['Input source bytes (scope)','Silver referenced Parquet'],
            [sm.get('source_verification_bytes',0),sm.get('output_parquet_bytes',0)])
        plt.ylabel('Measured bytes');plt.title('Source scope vs referenced batch bytes (may include reusable extras)');save('silver_volume')
    for layer in ['gold','models']:
        base=Path(gold['output_path'] if layer=='gold' else evaluation['output_path'])
        volume.append(sum(p.stat().st_size for p in base.rglob('*') if p.is_file()))
    plt.figure(figsize=(7,4));plt.bar(['Gold output','Models/evaluation output'],volume);plt.ylabel('Measured bytes on filesystem');plt.title('Physical outputs (raw input is unchanged)');save('volume')
    summary=dict(figures=paths,output_path=str(output),gold_coverage=coverage,
                 benchmark_records=benchmark_records,silver_stats=silver_stats,corpus_denominator=corpus,corpus_evidence=str(inventory_path),limitations=['Gold distributions are capped experimental anchors, not whole-corpus prevalence.',
                 'Trajectory uses at most 1000 anchors from one replay; no player names exported.',
                 'Benchmarks figure exists only when measured benchmark JSON is available.'])
    (output/'report.json').write_text(json.dumps(summary,indent=2,sort_keys=True))
    return summary
