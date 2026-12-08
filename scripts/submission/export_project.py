#!/usr/bin/env python3
"""Create a new reviewable public tree, excluding local coordination and data."""
from __future__ import annotations
import argparse,json,os,re,shutil,sys,uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
EXCLUDED_DIRS={'.git','.codex','.venv','venv','__pycache__','.pytest_cache','.ipynb_checkpoints',
               'artifacts','outputs','work','agents','agentes','node_modules','.cache'}
EXCLUDED_FILES={'AGENTS.md','configs/local.toml','docs/agent-setup.md','docs/stage1-coordination.md',
                'docs/decisions/0004-agents.md','docs/validation/setup-report.md',
                'requirements-presentation.txt','scripts/submission/create_video.py',
                'docs/submission/video_script.md','results/video_manifest.json'}
BINARY={'.osr','.osu','.npy','.parquet','.zip','.7z','.tar','.gz','.mp4','.mov','.mp3','.wav','.pdf','.pptx','.docx'}
ALLOW_TOP={'.github','README.md','LICENSE','LICENSE.md','.gitignore','pyproject.toml','requirements.txt',
           'requirements-lock.txt','requirements-discovery.txt','requirements-presentation.txt','src','scripts','tests','notebooks','docs','configs','results'}


def private_paths(text: str) -> str:
    replacements=[('$DATASET_ROOT','$DATASET_ROOT'),
        ('$OUTPUT_ROOT','$OUTPUT_ROOT'),
        (str(ROOT),'$PROJECT_ROOT'),('$HOME','$HOME')]
    for before,after in sorted(replacements,key=lambda x:-len(x[0])):text=text.replace(before,after)
    text=re.sub(r'$HOME/\s\"\'`]+', '$HOME',text)
    text=re.sub(r'${MEDIA_ROOT}/\s\"\'`]+','${MEDIA_ROOT}',text)
    return '\n'.join(line for line in text.split('\n') if not re.search(r'co-authored-by\s*:',line,re.I))


def clean_json(value, key=None):
    if isinstance(value,dict):
        return {k:(None if key in ('playerName','replayHash','beatmapHash') and k in ('numeric_min','numeric_max') else clean_json(v,k)) for k,v in value.items()}
    if isinstance(value,list):return [clean_json(v,key) for v in value]
    if isinstance(value,str):
        # Public evidence retains aggregates; full identifiers and original
        # checksums remain only in the local audit artifacts.
        return re.sub(r'(?<![0-9a-fA-F])[0-9a-fA-F]{32,64}(?![0-9a-fA-F])',
                      '[REDACTED_IDENTIFIER]', private_paths(value))
    return value


def markdown_links(text: str, relative: Path, included: set[str]) -> str:
    def repair(match):
        label,target=match.group(1),match.group(2)
        if '://' in target or target.startswith(('#','$')):return match.group(0)
        dest=Path(os.path.normpath(str(relative.parent/target.split('#')[0])))
        if str(dest) in included:return match.group(0)
        return label+' (documentación local omitida)' if str(dest) in EXCLUDED_FILES else match.group(0)
    text=re.sub(r'\[([^\]]+)\]\(([^)]+)\)',repair,text)
    # Exclude local role ADR rows and coordination-only bullets from public prose.
    text='\n'.join(line for line in text.split('\n') if not re.search(r'0004|\.codex/|AGENTS\.md|agent-setup|stage1-coordination',line))
    return text


def export(destination: Path) -> dict:
    destination=destination.resolve()
    if destination==ROOT or destination.is_relative_to(ROOT):raise ValueError('Export must be outside source repository')
    if destination.exists():raise FileExistsError('Destination exists; choose a new directory, never overwrite reviewed export')
    selected=[]
    for base,dirs,files in os.walk(ROOT):
        dirs[:]=sorted(d for d in dirs if d not in EXCLUDED_DIRS and not (Path(base)==ROOT and d=='data'))
        for filename in sorted(files):
            path=Path(base)/filename;rel=path.relative_to(ROOT)
            if filename.endswith('.executed.ipynb'):continue
            if rel.parts[0] not in ALLOW_TOP or str(rel) in EXCLUDED_FILES or path.is_symlink():continue
            if rel.parts[0]=='configs' and filename not in ('example.toml','README.md'):continue
            limit = 10*1024**2 if path.suffix=='.ipynb' else 2*1024**2
            if path.suffix.lower() in BINARY or path.stat().st_size>limit:continue
            if path.suffix in ('.pyc','.pyo') or filename.endswith(('.log','.lock')) and filename!='requirements-lock.txt':continue
            selected.append((path,rel))
    included={str(rel) for _,rel in selected};stage=destination.parent/f'.{destination.name}.staging-{uuid.uuid4().hex}'
    stage.mkdir(parents=True)
    for path,rel in selected:
        target=stage/rel;target.parent.mkdir(parents=True,exist_ok=True)
        if rel.parts[0]=='results' and path.suffix.lower()=='.png':
            shutil.copyfile(path,target)
            continue
        try:text=path.read_text(encoding='utf-8')
        except UnicodeError:raise ValueError(f'Unexpected binary in export: {rel}')
        if path.suffix in ('.json','.ipynb'):
            value=clean_json(json.loads(text))
            if path.suffix=='.ipynb':
                for cell in value.get('cells',[]):
                    if cell.get('cell_type')=='code':cell['outputs']=[];cell['execution_count']=None
            text=json.dumps(value,indent=2,ensure_ascii=False)+'\n'
        else:
            text=private_paths(text)
            if path.suffix=='.md':text=markdown_links(text,rel,included)
        target.write_text(text,encoding='utf-8')
    # New tree is inspectable without any Git history, remote or author trailers.
    report={'schema_version':'1.0.0','files':len(selected),'exclusions':['local coordination','local config','environments','Git','raw data','Parquet','large media','video and video-generation tooling'],
            'sanitization':['private paths','playerName numeric extrema','JSON hash identifiers (full checksums retained locally)','notebook outputs','coauthor trailers']}
    (stage/'PUBLIC_EXPORT.json').write_text(json.dumps(report,indent=2)+'\n')
    os.rename(stage,destination)
    return dict(report,destination=str(destination))

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--destination',type=Path,default=ROOT.parent/'osu-coach-public');args=parser.parse_args()
    print(json.dumps(export(args.destination),indent=2))
