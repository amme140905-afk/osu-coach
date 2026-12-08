#!/usr/bin/env python3
"""Read-only, streaming discovery; no frame decoding, network or dataset mutation."""
import argparse, ast, collections, csv, hashlib, importlib.util, json, math, os, platform, shutil, struct, time
from pathlib import Path

def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--root', type=Path, required=True); ap.add_argument('--output', type=Path, required=True); args = ap.parse_args()
    start = time.perf_counter(); root = args.root.resolve()
    if not root.is_dir(): ap.error('root must be an existing directory')
    if args.output.resolve().is_relative_to(root): ap.error('output must be outside source dataset')
    inventory = {}; smallest = {}; largest = {}; names = {}; replay_keys = set(); beatmap_keys = set()
    for directory, dirs, files in os.walk(root):
        key = str(Path(directory).relative_to(root)); names[key] = set(); item = {'zero_byte_files': 0, 'files': 0, 'bytes': 0, 'extensions': {}, 'min_bytes': None, 'max_bytes': 0, 'size_buckets': collections.Counter()}
        exts = collections.defaultdict(lambda: {'files': 0, 'bytes': 0})
        for name in files:
            p = Path(directory) / name; size = p.stat().st_size; ext = p.suffix.lower() or '<none>'
            names[key].add(p.stem); item['zero_byte_files'] += size == 0
            item['files'] += 1; item['bytes'] += size; item['min_bytes'] = size if item['min_bytes'] is None else min(item['min_bytes'], size); item['max_bytes'] = max(item['max_bytes'], size)
            exts[ext]['files'] += 1; exts[ext]['bytes'] += size; item['size_buckets'][str(int(math.log2(max(size, 1))))] += 1
            if key not in smallest or size < smallest[key][0]: smallest[key] = (size, name)
            if key not in largest or size > largest[key][0]: largest[key] = (size, name)
        item['extensions'] = dict(exts); inventory[key] = item
    cols = {}; mods = collections.Counter(); counts = collections.Counter(); candidates = []; selected_mods = set(); npy_headers = []
    with (root/'index.csv').open(newline='', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f); header = reader.fieldnames
        for c in header: cols[c] = {'nulls': 0, 'non_nulls': 0, 'types': collections.Counter(), 'numeric_min': None, 'numeric_max': None}
        for i, row in enumerate(reader):
            counts['rows'] += 1
            counts['malformed_extra_fields'] += None in row
            counts['malformed_missing_fields'] += any(v is None for k,v in row.items() if k is not None)
            for c in header:
                v = row[c]; st = cols[c]
                if v is None or v.strip() == '': st['nulls'] += 1; continue
                st['non_nulls'] += 1; typ = 'string'; number = None
                if v in ('True','False'): typ = 'boolean'
                else:
                    try: number = int(v); typ = 'integer'
                    except ValueError:
                        try: number = float(v); typ = 'float'
                        except ValueError: pass
                st['types'][typ] += 1
                if number is not None and math.isfinite(number):
                    st['numeric_min'] = number if st['numeric_min'] is None else min(st['numeric_min'], number); st['numeric_max'] = number if st['numeric_max'] is None else max(st['numeric_max'], number)
            rh = row['replayHash']; bh = row['beatmapHash']; counts['duplicate_replay_hash_rows'] += rh in replay_keys; replay_keys.add(rh); beatmap_keys.add(bh); mod = row['mods']; mods[mod] += 1
            for label,p in [('osr',root/'replays/osr'/f'{rh}.osr'),('npy',root/'replays/npy'/f'{rh}.npy'),('beatmap',root/'beatmaps'/f'{bh}.osu')]: counts[label+'_present' if p.is_file() else label+'_missing'] += 1
            if mod not in selected_mods and len(candidates) < 24:
                selected_mods.add(mod); candidates.append({'row_number_zero_based':i,'mods_index':mod})
    counts['unique_replay_hashes'] = len(replay_keys); counts['unique_beatmap_hashes'] = len(beatmap_keys)
    counts['osr_unindexed_unique_stems'] = len(names['replays/osr'] - replay_keys)
    counts['npy_unindexed_unique_stems'] = len(names['replays/npy'] - replay_keys)
    counts['beatmap_unindexed_unique_stems'] = len(names['beatmaps'] - beatmap_keys)
    # NPY header-only inspection (never np.load/pickle). Filenames intentionally excluded.
    for key, (_,name) in [('smallest',smallest['replays/npy']), ('largest',largest['replays/npy'])]:
        with (root/'replays/npy'/name).open('rb') as f:
            magic = f.read(6); version = list(f.read(2))
            if magic != b'\x93NUMPY' or version not in ([1,0],[2,0],[3,0]): raise ValueError('unsupported NPY header')
            n = struct.unpack('<H' if version[0] == 1 else '<I',f.read(2 if version[0] == 1 else 4))[0]
            if n > 65536: raise ValueError('NPY header exceeds 64KiB')
            payload = f.read(n)
        npy_headers.append({'selection':key,'magic_valid':magic==b'\x93NUMPY','version':version,'header':ast.literal_eval(payload.decode('latin1').strip())})
    mem = {}
    with open('/proc/meminfo') as f:
        for line in f:
            k,v = line.split(':',1)
            if k in ('MemTotal','MemAvailable','SwapTotal','SwapFree'): mem[k] = v.strip()
    env = {'python':platform.python_version(),'platform':platform.platform(),'logical_cpus':os.cpu_count(),'memory':mem,'disk_free_bytes':shutil.disk_usage(root).free,'executables':{x:shutil.which(x) for x in ('python3','java','spark-submit')},'python_modules':{x:importlib.util.find_spec(x) is not None for x in ('osrparse','numpy','pyspark','pyarrow','pandas','sklearn')}}
    result = {'schema_version':'discovery_v1','source_root':str(root),'read_only':True,'inventory':inventory,'index':{'header':header,'columns':cols,'counts':counts,'mods':mods},'sample_candidates':candidates,'npy_headers':npy_headers,'environment':env,'elapsed_seconds':time.perf_counter()-start,'limitations':['Index statistics infer lexical types, not semantic validity.','Presence checks do not establish decoding validity; uniqueness checked on metadata hash sets (not full rows), peak memory not measured.','No OSR/OSU content read except two NPY headers.','Sample candidates cover first encountered distinct mods, not random or representative of the population.']}
    args.output.parent.mkdir(parents=True,exist_ok=True); args.output.write_text(json.dumps(result,indent=2,ensure_ascii=False)+'\n'); print(json.dumps({'output':str(args.output),'counts':counts,'seconds':result['elapsed_seconds']}))
if __name__ == '__main__': main()
