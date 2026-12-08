#!/usr/bin/env python3
"""Decode <=24 selected OSR, <=16 MiB input; output aggregate evidence, no names/hashes."""
import argparse, collections, csv, hashlib, importlib.metadata, json, lzma, math, struct, time, zlib
from pathlib import Path
from osrparse import Replay

def raw_payload(data, cap):
    """Locate legacy OSR LZMA bytes with bounded string/header traversal."""
    pos = 5
    def skip_string(pos):
        marker = data[pos]; pos += 1
        if marker == 0: return pos
        if marker != 11: raise ValueError('invalid string marker')
        n = shift = 0
        while True:
            b = data[pos]; pos += 1; n |= (b & 127) << shift; shift += 7
            if shift > 63: raise ValueError('oversized string length')
            if not b & 128: break
        if pos+n > len(data): raise ValueError('truncated string')
        return pos+n
    for _ in range(3): pos = skip_string(pos)
    pos += 23; pos = skip_string(pos); pos += 8
    n = struct.unpack_from('<I', data, pos)[0]; pos += 4
    if pos+n > len(data): raise ValueError('truncated compressed payload')
    dec = lzma.LZMADecompressor(memlimit=64*1024**2); payload = dec.decompress(data[pos:pos+n],max_length=cap+1)
    if dec.unused_data: raise ValueError('trailing compressed data')
    if len(payload)>cap or not dec.eof: raise ValueError('payload expansion cap exceeded')
    return payload

def stats(values):
    if not values:return {'count':0}
    ordered = sorted(values); return {'count':len(values),'min':ordered[0],'p50':ordered[len(ordered)//2],'p95':ordered[min(len(ordered)-1,int(len(ordered)*.95))],'max':ordered[-1]}

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--root',type=Path,required=True);ap.add_argument('--inventory',type=Path,required=True);ap.add_argument('--output',type=Path,required=True);ap.add_argument('--max-files',type=int,default=24);ap.add_argument('--max-input-bytes',type=int,default=16*1024**2);args=ap.parse_args()
    if args.output.resolve().is_relative_to(args.root.resolve()): ap.error('output must be outside source dataset')
    if not args.root.is_dir(): ap.error('root must be an existing directory')
    if not 0 < args.max_files <=24 or not 0<args.max_input_bytes<=16*1024**2: ap.error('hard caps: 24 files, 16 MiB')
    inventory=json.loads(args.inventory.read_text()); targets={x['row_number_zero_based'] for x in inventory['sample_candidates'][:args.max_files]}; rows=[]
    with (args.root/'index.csv').open(newline='',encoding='utf-8-sig') as f:
        for i,row in enumerate(csv.DictReader(f)):
            if i in targets: rows.append((i,row))
            if len(rows)==len(targets):break
    results=[]; total=0; map_bytes_read=0; attempted=0; start=time.perf_counter(); frame_tot=0; raw_tot=0; typed_tot=0; compressed_tot=0; samples_dt=[]
    for i,row in rows:
        p=args.root/'replays/osr'/f"{row['replayHash']}.osr"; size=p.stat().st_size
        if total+size>args.max_input_bytes: results.append({'row_number_zero_based':i,'status':'budget_skipped','input_bytes':size});continue
        attempted+=1; tick=time.perf_counter()
        try:
            with p.open('rb') as source: data=source.read(min(size+1,args.max_input_bytes-total+1))
            total+=len(data)
            if len(data)!=size or total>args.max_input_bytes: raise ValueError('source changed or input budget exceeded')
            payload=raw_payload(data,32*1024**2); replay=Replay.from_string(data); raw=[v.split('|') for v in payload.decode('ascii').rstrip(',').split(',')]; events=replay.replay_data
            if replay.mode.value != 0: raise ValueError('sample audit supports standard only; mode unsupported')
            dts=[e.time_delta for e in events]; samples_dt.extend(dts); xs=[e.x for e in events if hasattr(e,'x')]; ys=[e.y for e in events if hasattr(e,'y')]; key_counts=collections.Counter(int(e.keys) for e in events if hasattr(e,'keys'))
            typed=bytearray()
            for j,e in enumerate(events): typed.extend(struct.pack('<qIddI',i,j,getattr(e,'x',float('nan')),getattr(e,'y',float('nan')),int(getattr(e,'keys',0))))
            # 32 bytes/frame excludes dt! Add signed int64 dt to yield 40-byte row estimate.
            typed_bytes=len(typed)+8*len(events); compressed_bytes=len(zlib.compress(typed)); frame_tot+=len(events);raw_tot+=len(payload);typed_tot+=typed_bytes;compressed_tot+=compressed_bytes
            mp=args.root/'beatmaps'/f"{row['beatmapHash']}.osu"; map_md5_match=None; map_size=0
            if mp.is_file() and mp.stat().st_size<=32*1024**2:
                md5=hashlib.md5()
                with mp.open('rb') as mf:
                    while chunk:=mf.read(65536):
                        map_size+=len(chunk)
                        if map_size>32*1024**2: raise ValueError('map input budget exceeded')
                        md5.update(chunk)
                map_bytes_read+=map_size; map_md5_match=md5.hexdigest()==row['beatmapHash']
            raw_special=[{'ordinal':j,'dt':int(v[0]),'x':float(v[1]),'y':float(v[2]),'keys':int(v[3])} for j,v in enumerate(raw) if (j<2 and float(v[1])==256 and float(v[2])==-500) or int(v[0])==-12345]
            info={'row_number_zero_based':i,'status':'ok','input_bytes':size,'map_bytes_read':map_size,'source_sha256':hashlib.sha256(data).hexdigest(),'mods_index':int(row['mods']),'mods_xor':replay.mods.value ^ int(row['mods']),'mode':replay.mode.value,'game_version':replay.game_version,'mods':replay.mods.value,'mods_index_match':replay.mods.value==int(row['mods']),'header_replay_hash_matches_index':replay.replay_hash==row['replayHash'],'content_md5_matches_index_replay_hash':hashlib.md5(data).hexdigest()==row['replayHash'],'header_beatmap_hash_matches_index':replay.beatmap_hash==row['beatmapHash'],'map_content_md5_matches_index':map_md5_match,'performance_score_matches_index':replay.score==int(row['performance-Score']),'raw_payload_bytes':len(payload),'raw_event_count_including_special':len(raw),'decoded_frames':len(events),'raw_special_events':raw_special,'rng_seed_present':replay.rng_seed is not None,'dt_ms':stats(dts),'dt_negative':sum(x<0 for x in dts),'dt_zero':dts.count(0),'sum_decoded_dt_ms':sum(dts),'sum_raw_non_rng_dt_ms':sum(int(v[0]) for v in raw if int(v[0])!=-12345),'x':stats(xs),'y':stats(ys),'outside_standard_playfield':sum(not(0<=e.x<=512 and 0<=e.y<=384) for e in events if hasattr(e,'x') and hasattr(e,'y')),'nonfinite_xy':sum(not(math.isfinite(e.x) and math.isfinite(e.y)) for e in events if hasattr(e,'x') and hasattr(e,'y')),'keys_counts':dict(key_counts),'first_three_decoded':[{'dt':e.time_delta,'x':getattr(e,'x',None),'y':getattr(e,'y',None),'keys':int(getattr(e,'keys',0))} for e in events[:3]],'typed_estimate_bytes_40_per_frame':typed_bytes,'zlib_proxy_bytes_excluding_dt':compressed_bytes,'decode_and_audit_seconds':time.perf_counter()-tick}
            results.append(info)
        except Exception as exc: results.append({'row_number_zero_based':i,'status':'error','error_type':type(exc).__name__,'input_bytes':size})
    all_osr_bytes=inventory['inventory']['replays/osr']['bytes']; expansion=typed_tot/total if total else None
    result={'schema_version':'sample_v1','osrparse_version':importlib.metadata.version('osrparse'),'selection':'first encountered distinct index mods; deliberate coverage sample, NOT population random','budget':{'max_files':args.max_files,'max_input_bytes':args.max_input_bytes,'max_payload_bytes_per_file':32*1024**2},'files_selected':len(rows),'files_attempted':attempted,'files_succeeded':sum(r['status']=='ok' for r in results),'osr_input_bytes_read':total,'map_bytes_read':map_bytes_read,'index_bytes_read':None,'decoded_frames':frame_tot,'raw_payload_bytes':raw_tot,'typed_bytes_estimate':typed_tot,'typed_expansion_ratio':expansion,'full_typed_projection_bytes_biased_sample':all_osr_bytes*expansion if expansion else None,'zlib_proxy_bytes_excluding_dt':compressed_tot,'dt_ms':stats(samples_dt),'elapsed_seconds':time.perf_counter()-start,'samples':results,'limitations':['Byte counters cover OSR and sampled maps only; index I/O and metadata I/O are not measured.','No claim of population prevalence: selection covers mods and early index rows.','Typed projection assumes 40 bytes/frame; excludes Parquet encoding, metadata, null masks, features, intermediates, retries and filesystem overhead.','zlib proxy is not measured Parquet and omits dt; cannot predict disk budget safely.','osrparse removes initialization events and RNG sentinel; raw counts are audited independently.','Sample input is capped, raw expansion capped 32 MiB/file before osrparse; no full dataset decoding.']}
    args.output.write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k not in ('samples','limitations','dt_ms')}))
if __name__=='__main__':main()
