"""Bounded Spark batch ingestion, immutable commits, incremental source identities."""
from pathlib import Path
import csv
import hashlib
import json
import re
import time
import uuid
from osu_coach.decoding.osr import decode_replay,SCHEMA_VERSION,DECODER_VERSION
from osu_coach.storage.commits import atomic_json,committed,publish,require_space,sha256_file


def _identity(value):return hashlib.sha256(json.dumps(value,sort_keys=True).encode()).hexdigest()

def _partitions(cfg):return int(cfg.get('spark',{}).get('partitions',2))


def ingest_bronze(spark,cfg):
    """Ingest full CSV with explicit lexical schema; exclude player/summary/URL."""
    from pyspark.sql import functions as F
    from osu_coach.contracts.schemas import INDEX_CSV_SCHEMA
    require_space(cfg);source=Path(cfg['paths']['input'])/'index.csv'
    source_hash=sha256_file(source);key=_identity({'source_sha256':source_hash,'schema':SCHEMA_VERSION,'stage':'bronze-v1'})
    destination=Path(cfg['paths']['bronze'])/key;manifest=committed(destination)
    reused=manifest is not None
    if manifest is None:
        if destination.exists():destination=Path(cfg['paths']['bronze'])/(key+'-repair-'+uuid.uuid4().hex)
        staging=Path(cfg['paths']['tmp'])/('bronze-'+uuid.uuid4().hex)
        df=spark.read.option('header',True).option('multiLine',True).option('escape','"').option('mode','FAILFAST').schema(INDEX_CSV_SCHEMA).csv(str(source))
        df=df.drop('summary','playerName','osrReplayUrl').withColumnRenamed('index_row','row_index')
        df=df.withColumn('row_index',F.col('row_index').cast('long')).withColumn('mods',F.col('mods').cast('long')).withColumn('schema_version',F.lit(SCHEMA_VERSION))
        df.repartition(_partitions(cfg)).write.mode('error').parquet(str(staging/'index'))
        count=spark.read.parquet(str(staging/'index')).count()
        manifest=publish(staging,destination,{'stage':'bronze','schema_version':SCHEMA_VERSION,'source_sha256':source_hash,'rows':count,'source_bytes':source.stat().st_size})
    result={'index_path':str(destination/'index'),'snapshot_path':str(destination/'_COMMIT.json'),'metrics':{'index_rows':manifest['rows'],'reused':reused,'source_bytes':manifest['source_bytes']}}
    atomic_json(Path(cfg['paths']['control'])/'bronze_latest.json',result)
    return result


def _select(cfg,selection,sample_size):
    if not 1<=sample_size<=1000000:raise ValueError('invalid_sample_size')
    if selection=='discovery':
        # Repository discovery manifest contains row positions only, never PII.
        manifest=Path(__file__).resolve().parents[3]/'docs/data/discovery_inventory.json'
        wanted={x['row_number_zero_based'] for x in json.loads(manifest.read_text())['sample_candidates'][:sample_size]}
        if sample_size>len(wanted):raise ValueError('discovery_has_only_24_rows')
    elif selection in ('first','prefix','first_n'):wanted=set(range(sample_size))
    else:raise ValueError('selection_must_be_discovery_or_first')
    selected=[];root=Path(cfg['paths']['input'])
    with (root/'index.csv').open(newline='',encoding='utf-8-sig') as f:
        for i,row in enumerate(csv.DictReader(f)):
            if i in wanted:
                replay_hash=row['replayHash'];beatmap_hash=row['beatmapHash']
                if not re.fullmatch('[0-9a-fA-F]{32}',replay_hash) or not re.fullmatch('[0-9a-fA-F]{32}',beatmap_hash):raise ValueError('invalid_index_hash')
                relative='replays/osr/'+replay_hash+'.osr';path=root/relative
                exists=path.is_file();source_bytes=path.stat().st_size if exists else 0
                # Source identity verified each run even when a prior commit exists.
                selected.append({'row_index':i,'relative_path':relative,'index_replay_hash':replay_hash,
                    'index_beatmap_hash':beatmap_hash,'mods_index':int(row['mods']),
                    'source_sha256':sha256_file(path) if exists else None,'source_bytes':source_bytes})
            if len(selected)==len(wanted):break
    if len(selected)!=len(wanted):raise ValueError('selection_incomplete')
    return selected


def _decode_item(item,root,processing):
    try:
        decoded=decode_replay(Path(root)/item['relative_path'],index_mods=item['mods_index'],
            index_replay_hash=item['index_replay_hash'],index_beatmap_hash=item['index_beatmap_hash'],
            max_source_bytes=int(processing.get('max_source_bytes',2097152)),max_decoded_bytes=int(processing.get('max_decoded_bytes',33554432)),lzma_memory_bytes=int(processing.get('lzma_memory_bytes',67108864)))
        if decoded['replay']['replay_id']!=item['source_sha256']:raise ValueError('source_changed_after_selection')
        decoded['replay']['source_relative_path']=item['relative_path'];return decoded
    except Exception as exc:
        return {'replay':dict(replay_id=item['source_sha256'],source_relative_path=item['relative_path'],source_bytes=item['source_bytes'],
            source_md5=None,index_replay_hash=item['index_replay_hash'],header_replay_hash=None,index_beatmap_hash=item['index_beatmap_hash'],header_beatmap_hash=None,
            mods_index=item['mods_index'],mods_raw=None,mode=None,game_version=None,raw_event_count=0,cursor_event_count=0,
            schema_version=SCHEMA_VERSION,decoder_version=DECODER_VERSION,status='error',error_code=type(exc).__name__+':'+str(exc)[:160],quality_flags=[]),'frames':[]}


def read_silver(spark, silver):
    """Read per-batch assigned source scopes; never silently deduplicate events."""
    from pyspark.sql import functions as F
    from osu_coach.contracts.schemas import FRAMES_SCHEMA,REPLAYS_SCHEMA
    frames=None;replays=None
    for part in silver['batch_selections']:
        f=spark.read.schema(FRAMES_SCHEMA).parquet(part['frames_path']).filter(F.col('replay_id').isin(part['replay_ids']))
        r=spark.read.schema(REPLAYS_SCHEMA).parquet(part['replays_path']).filter(F.col('source_relative_path').isin(part['relative_paths']))
        frames=f if frames is None else frames.unionByName(f)
        replays=r if replays is None else replays.unionByName(r)
    return (frames if frames is not None else spark.createDataFrame([],FRAMES_SCHEMA),
            replays if replays is not None else spark.createDataFrame([],REPLAYS_SCHEMA))


def process_silver(spark,cfg,selection='discovery',sample_size=24,fail_after_write=False):
    """Publish missing source units; batch Parquet may contain unselected extras.

    Consumers MUST call read_silver or filter selected_replay_ids. fail_after_write
    deliberately leaves unpublished staging to test re-execution without duplicates.
    """
    from pyspark import StorageLevel
    from osu_coach.contracts.schemas import FRAMES_SCHEMA,REPLAYS_SCHEMA
    start=time.perf_counter();require_space(cfg);processing=cfg.get('processing',{});size=int(processing.get('batch_size',25))
    if size<1:raise ValueError('invalid_batch_size')
    semantic={k:processing.get(k,d) for k,d in [('max_source_bytes',2097152),('max_decoded_bytes',33554432),('lzma_memory_bytes',67108864)]}
    selected=_select(cfg,selection,sample_size)
    selection_id=_identity({'selection':selection,'items':selected,'schema':SCHEMA_VERSION,'decoder':DECODER_VERSION,'semantic':semantic})
    selection_path=Path(cfg['paths']['control'])/'selections'/(selection_id+'.json')
    atomic_json(selection_path,{'selection':selection,'selection_id':selection_id,'items':selected,'method':'index row positions; discovery distinct mods or deterministic first N; no randomness'})
    metrics={'files_selected':len(selected),'files_attempted':0,'files_succeeded':0,'files_failed':0,'files_reused':0,'osr_bytes_processed':0,
        'source_verification_bytes':sum(x['source_bytes'] for x in selected),'replays_effective':0,'frames_effective':0,'cursor_frames_effective':0,'frames_new':0,'output_parquet_bytes':0}
    root_batches=Path(cfg['paths']['silver'])/'batches'
    wanted={_identity(item):item for item in selected};assigned={};assigned_origin={};referenced={}
    # Reuse only manifests whose complete Parquet checksums are valid. Ledger keys
    # include source bytes/hash and index metadata, not just filenames or row order.
    for manifest_path in sorted(root_batches.glob('*/_COMMIT.json')):
        try:raw=json.loads(manifest_path.read_text())
        except (ValueError,OSError):continue
        if not isinstance(raw,dict):continue
        if raw.get('decoder_version')!=DECODER_VERSION or raw.get('schema_version')!=SCHEMA_VERSION or raw.get('semantic')!=semantic:continue
        matches=[item for item in raw.get('sources',[]) if _identity(item) in wanted and _identity(item) not in assigned]
        if not matches:continue
        manifest=committed(manifest_path.parent)
        if manifest is None or 'source_results' not in manifest:continue
        results={r['source_relative_path']:r for r in manifest['source_results']}
        for item in matches:
            key=_identity(item)
            if item['relative_path'] in results:
                assigned[key]=results[item['relative_path']];assigned_origin[key]=str(manifest_path.parent)
        referenced[str(manifest_path.parent)]=manifest
    metrics['files_reused']=len(assigned)
    missing=[item for item in selected if _identity(item) not in assigned]
    for offset in range(0,len(missing),size):
        require_space(cfg);items=missing[offset:offset+size]
        batch_id=_identity({'items':items,'decoder':DECODER_VERSION,'schema':SCHEMA_VERSION,'semantic':semantic})
        destination=root_batches/batch_id
        if destination.exists() and committed(destination) is None:
            # Preserve corrupt historical evidence; rebuild into a distinct directory.
            destination=root_batches/(batch_id+'-repair-'+uuid.uuid4().hex)
        staging=Path(cfg['paths']['tmp'])/('silver-'+uuid.uuid4().hex)
        root=str(cfg['paths']['input']);proc=dict(processing)
        decoded=spark.sparkContext.parallelize(items,min(len(items),_partitions(cfg))).map(lambda item:_decode_item(item,root,proc)).persist(StorageLevel.DISK_ONLY)
        try:
            replays=spark.createDataFrame(decoded.map(lambda x:x['replay']),REPLAYS_SCHEMA)
            replay_rows=[r.asDict() for r in replays.collect()] # bounded batch metadata only
            frames=spark.createDataFrame(decoded.flatMap(lambda x:x['frames']),FRAMES_SCHEMA)
            frames.repartition(_partitions(cfg)).write.mode('error').parquet(str(staging/'frames'))
            replays.coalesce(1).write.mode('error').parquet(str(staging/'replays'))
            expected=sum(r['raw_event_count'] for r in replay_rows)
            actual=spark.read.parquet(str(staging/'frames')).count()
            if actual!=expected:raise ValueError('frame_count_roundtrip_mismatch')
            if fail_after_write:raise RuntimeError('injected_failure_after_write')
            success=[r for r in replay_rows if r['status']=='ok']
            manifest=publish(staging,destination,{'batch_id':batch_id,'stage':'silver','schema_version':SCHEMA_VERSION,'decoder_version':DECODER_VERSION,'semantic':semantic,
                'selected':len(items),'succeeded':len(success),'failed':len(items)-len(success),'osr_bytes_processed':sum(r['source_bytes'] for r in success),
                'frames':expected,'cursor_frames':sum(r['cursor_event_count'] for r in success),'sources':items,'source_results':replay_rows})
            metrics['files_attempted']+=len(items);metrics['osr_bytes_processed']+=manifest['osr_bytes_processed'];metrics['frames_new']+=expected
            for item in items:
                assigned[_identity(item)]=next(r for r in replay_rows if r['source_relative_path']==item['relative_path']);assigned_origin[_identity(item)]=str(destination)
            referenced[str(destination)]=manifest
        finally:decoded.unpersist()
    for result in assigned.values():
        metrics['files_succeeded']+=result['status']=='ok';metrics['files_failed']+=result['status']!='ok'
        metrics['replays_effective']+=result['status']=='ok';metrics['frames_effective']+=result['raw_event_count'];metrics['cursor_frames_effective']+=result['cursor_event_count']
    metrics['output_parquet_bytes']=sum(p.stat().st_size for directory in referenced for p in Path(directory).rglob('*.parquet'))
    metrics['stored_source_units_in_referenced_batches']=sum(len(m['sources']) for m in referenced.values())
    metrics['elapsed_seconds']=time.perf_counter()-start;metrics['replays_per_second_new']=metrics['files_attempted']/metrics['elapsed_seconds'];metrics['frames_per_second_new']=metrics['frames_new']/metrics['elapsed_seconds']
    snapshot_path=Path(cfg['paths']['control'])/'snapshots'/(selection_id+'.json')
    result={'frames_paths':[str(Path(d)/'frames') for d in referenced],'replays_paths':[str(Path(d)/'replays') for d in referenced],
        'batch_selections':[{'frames_path':str(Path(d)/'frames'),'replays_path':str(Path(d)/'replays'),
            'replay_ids':sorted({item['source_sha256'] for item in selected if item['source_sha256'] and assigned_origin[_identity(item)]==d}),
            'relative_paths':[item['relative_path'] for item in selected if assigned_origin[_identity(item)]==d]} for d in referenced],
        'selected_replay_ids':sorted({item['source_sha256'] for item in selected if item['source_sha256']}),
        'selected_relative_paths':[item['relative_path'] for item in selected],
        'metrics':metrics,'snapshot_path':str(snapshot_path),'selection_path':str(selection_path),
        'batch_commits':[str(Path(d)/'_COMMIT.json') for d in referenced],'schema_version':SCHEMA_VERSION}
    atomic_json(snapshot_path,result);return result
