"""Local filesystem publication: checksummed immutable directories and fsynced JSON."""
from pathlib import Path
import hashlib
import json
import os
import shutil
import uuid


def sha256_file(path):
    digest=hashlib.sha256()
    with Path(path).open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):digest.update(chunk)
    return digest.hexdigest()


def atomic_json(path, value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    temporary=path.with_name(path.name+'.tmp-'+uuid.uuid4().hex)
    with temporary.open('w') as f:
        json.dump(value,f,indent=2,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(temporary,path)
    fd=os.open(path.parent,os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)


def file_checksums(directory):
    directory=Path(directory)
    return {str(p.relative_to(directory)):sha256_file(p) for p in sorted(directory.rglob('*.parquet'))}


def committed(directory):
    directory=Path(directory);manifest=directory/'_COMMIT.json'
    if not manifest.is_file():return None
    try:
        payload=json.loads(manifest.read_text())
        if not isinstance(payload,dict):return None
        expected=payload['parquet_sha256']
        if not isinstance(expected,dict):return None
        if not expected or file_checksums(directory)!=expected:return None
        return payload
    except (OSError,ValueError,KeyError,TypeError):return None


def publish(staging, destination, manifest):
    staging=Path(staging);destination=Path(destination)
    manifest=dict(manifest,parquet_sha256=file_checksums(staging))
    if not manifest['parquet_sha256']:raise ValueError('no_parquet_files')
    # Flush data before publishing manifest and directory rename.
    for p in staging.rglob('*.parquet'):
        with p.open('rb') as f:os.fsync(f.fileno())
    atomic_json(staging/'_COMMIT.json',manifest)
    destination.parent.mkdir(parents=True,exist_ok=True)
    if destination.exists():raise FileExistsError('immutable_commit_exists_but_not_reusable')
    os.replace(staging,destination)
    fd=os.open(destination.parent,os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)
    return manifest


def require_space(cfg):
    paths=cfg['paths']; output=Path(paths['output']);output.mkdir(parents=True,exist_ok=True)
    reserve=cfg.get('reserve_external_bytes',cfg.get('resources',{}).get('reserve_external_bytes',20*1024**3))
    if shutil.disk_usage(output).free<int(reserve):raise OSError('external_disk_reserve')
    internal=Path(__file__).resolve().parents[3]
    reserve_internal=cfg.get('reserve_internal_bytes',cfg.get('resources',{}).get('reserve_internal_bytes',3*1024**3))
    if shutil.disk_usage(internal).free<int(reserve_internal):raise OSError('internal_disk_reserve')
