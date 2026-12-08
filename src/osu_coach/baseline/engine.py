"""Spark ML cursor baselines with common observations and train-only fitting."""
from __future__ import annotations
import hashlib
import json
import math
import os
import time
import uuid
from osu_coach.features.engine import artifact_checksums,artifacts_valid
from pathlib import Path


def summarize_predictions(predictions) -> dict:
    """Bounded Spark aggregates, with separate micro and per-replay macro metrics."""
    from pyspark.sql import functions as F
    p=predictions.withColumn('abs_x',F.abs(F.col('prediction_x')-F.col('target_x'))).withColumn(
        'abs_y',F.abs(F.col('prediction_y')-F.col('target_y')))
    p=p.withColumn('squared_distance',F.col('abs_x')**2+F.col('abs_y')**2).withColumn(
        'distance',F.sqrt('squared_distance'))
    def expressions():
        return [F.count('*').alias('examples'),F.avg('abs_x').alias('mae_x'),F.avg('abs_y').alias('mae_y'),
            F.avg('distance').alias('euclidean_mean'),F.sqrt(F.avg('squared_distance')).alias('rmse_spatial'),
            F.percentile_approx('distance',0.95,10000).alias('p95_euclidean')]
    micro=p.groupBy('model','split').agg(*expressions())
    per_replay=p.groupBy('model','split','replay_id').agg(*expressions())
    names=['mae_x','mae_y','euclidean_mean','rmse_spatial','p95_euclidean']
    macro=per_replay.groupBy('model','split').agg(F.count('*').alias('replays'),
        *[F.avg(k).alias(f'macro_{k}') for k in names])
    rows=micro.join(macro,['model','split']).orderBy('model','split').collect()
    return {'quantile_method':'Spark percentile_approx accuracy=10000',
            'rows':[r.asDict() for r in rows]}


def evaluate_models(spark, cfg: dict, gold: dict) -> dict:
    """Fit X/Y regressions on train only; score identical rows for every model."""
    from pyspark.sql import functions as F
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression
    started=time.monotonic()
    spec=dict(gold_fingerprint=gold['fingerprint'],model_version='spark-linear-v1',
              maxIter=int(cfg['ml'].get('max_iter',30)),regParam=float(cfg['ml'].get('reg_param',0.01)),elasticNetParam=0.0,solver='l-bfgs')
    fingerprint=hashlib.sha256(json.dumps(spec,sort_keys=True).encode()).hexdigest()
    output=Path(cfg['paths']['models'])/fingerprint[:16]
    manifest=output/'evaluation.json'
    if manifest.exists():
        saved=json.loads(manifest.read_text())
        if Path(saved['predictions_path']).exists() and Path(saved['model_x_path']).exists() and Path(saved['model_y_path']).exists() and artifacts_valid(output,saved.get('artifact_checksums',{})):
            return saved
        raise RuntimeError('Evaluation manifest refers to missing artifacts')
    stage=output.parent/f'.{output.name}.staging-{uuid.uuid4().hex}';stage.mkdir(parents=True)
    examples=spark.read.parquet(gold['examples_path'])
    feature_names=list(gold['feature_names'])
    expanded=examples
    for i,name in enumerate(feature_names):expanded=expanded.withColumn(f'f_{i}',F.col('features')[i])
    assembler=VectorAssembler(inputCols=[f'f_{i}' for i in range(len(feature_names))],outputCol='ml_features',handleInvalid='error')
    prepared=assembler.transform(expanded).persist()
    try:
        split_counts={r['split']:r['count'] for r in prepared.groupBy('split').count().collect()}
        if split_counts.get('train',0)<3:raise ValueError('Need at least 3 training examples; enlarge reproducible subset')
        train=prepared.filter(F.col('split')=='train')
        if not split_counts.get('test',0) or not split_counts.get('validation',0):
            raise ValueError('Validation/test split empty; enlarge subset without inspecting target errors')
        models=[]
        for axis in ['x','y']:
            estimator=LinearRegression(featuresCol='ml_features',labelCol=f'target_{axis}',predictionCol=f'prediction_{axis}',
                maxIter=spec['maxIter'],regParam=spec['regParam'],elasticNetParam=spec['elasticNetParam'],solver=spec['solver'],
                standardization=True,fitIntercept=True)
            model=estimator.fit(train); model.write().save(str(stage/f'linear_{axis}'));models.append(model)
        cols=['example_id','replay_id','split','target_x','target_y','t_anchor_ms','horizon_ms']
        persist=prepared.select(*cols,F.col('features')[0].alias('prediction_x'),F.col('features')[1].alias('prediction_y')).withColumn('model',F.lit('persistence'))
        velocity=prepared.select(*cols,(F.col('features')[0]+F.col('features')[5]*F.col('horizon_ms')).alias('prediction_x'),
            (F.col('features')[1]+F.col('features')[6]*F.col('horizon_ms')).alias('prediction_y')).withColumn('model',F.lit('constant_velocity'))
        linear=models[1].transform(models[0].transform(prepared)).select(*cols,'prediction_x','prediction_y').withColumn('model',F.lit('linear_regression'))
        predictions=persist.unionByName(velocity).unionByName(linear).persist()
        try:
            count=predictions.count()
            if count != 3*sum(split_counts.values()):raise RuntimeError('model coverage differs')
            if predictions.filter(F.isnan('prediction_x')|F.isnan('prediction_y')|
                (F.abs('prediction_x')==float('inf'))|(F.abs('prediction_y')==float('inf'))).limit(1).count():
                raise RuntimeError('Nonfinite prediction')
            metrics=summarize_predictions(predictions)
            predictions.write.mode('error').parquet(str(stage/'predictions'))
            result=dict(schema_version='1.0.0',fingerprint=fingerprint,output_path=str(output),
                predictions_path=str(output/'predictions'),metrics=metrics,metrics_path=str(output/'evaluation.json'),
                model_x_path=str(output/'linear_x'),model_y_path=str(output/'linear_y'),
                split_counts=split_counts,training_split='train',model_spec=spec,
                gold_manifest=gold,elapsed_seconds=time.monotonic()-started,
                limitations=['Replay-only split does not establish player or beatmap generalization.',
                              'Interpolated targets are a reference trajectory, not physical samples.',
                              'Train metrics are in-sample; compare validation and test separately.',
                              'No claim that regression improves over trivial baselines.'])
            result['artifact_checksums']=artifact_checksums(stage)
            (stage/'evaluation.json').write_text(json.dumps(result,indent=2,sort_keys=True,allow_nan=False))
            output.parent.mkdir(parents=True,exist_ok=True);os.rename(stage,output)
            return result
        finally:predictions.unpersist()
    finally:prepared.unpersist()
