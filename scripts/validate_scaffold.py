"""Validate planning scaffold only; standard library, no dataset or Spark access."""
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {'architect', 'data_engineer', 'ml_engineer', 'validation_engineer'}
role_config = ROOT / '.codex/config.toml'
if role_config.exists():
    config = tomllib.loads((ROOT / '.codex/config.toml').read_text())
    assert config['features']['multi_agent'] is True
    agents = config['agents']
    assert agents['max_threads'] == 4
    assert agents['max_depth'] == 1
    assert set(agents) - {'max_threads', 'max_depth'} == EXPECTED
    for name in sorted(EXPECTED):
        entry = agents[name]
        assert entry['description'].strip(), name
        role_path = (ROOT / '.codex' / entry['config_file']).resolve()
        assert role_path.is_relative_to(ROOT / '.codex/agents'), role_path
        role = tomllib.loads(role_path.read_text())
        assert set(role) == {'developer_instructions'}, role_path
        assert role['developer_instructions'].strip(), role_path
for doc in ROOT.rglob('*.md'):
    for target in re.findall(r'\[[^\]]*\]\(([^)]+)\)', doc.read_text()):
        if '://' in target or target.startswith(('#','$')):
            continue
        dest = (doc.parent / target.split('#')[0]).resolve()
        assert dest.is_relative_to(ROOT), (doc, target)
        assert dest.exists(), (doc, target)
for area in ['contracts', 'ingestion', 'decoding', 'features', 'storage', 'analysis', 'baseline']:
    assert (ROOT / 'src/osu_coach' / area).is_dir(), area
print('PASS: optional local role configuration, document links and project scaffold.')
