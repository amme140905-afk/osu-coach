"""Explicit published Spark schemas, v1.0.0. Imports Spark only in this module."""
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, DoubleType, ArrayType

def _schema(fields):
    types={'s':StringType(),'l':LongType(),'i':IntegerType(),'d':DoubleType(),'a':ArrayType(StringType(),False)}
    return StructType([StructField(name,types[kind],True) for name,kind in fields])

FRAMES_SCHEMA=_schema([(x,t) for x,t in [
('replay_id','s'),('raw_event_index','i'),('decoder_event_index','i'),('dt_raw_ms','l'),
('t_raw_replay_ms','l'),('t_decoder_ms','l'),('decoder_clock_offset_ms','l'),('x_raw','d'),('y_raw','d'),
('keys_raw','l'),('frame_kind','s'),('mods_raw','l'),('quality_flags','a'),('schema_version','s'),('decoder_version','s')]])
REPLAYS_SCHEMA=_schema([('replay_id','s'),('source_relative_path','s'),('source_bytes','l'),('source_md5','s'),
('index_replay_hash','s'),('header_replay_hash','s'),('index_beatmap_hash','s'),('header_beatmap_hash','s'),
('mods_index','l'),('mods_raw','l'),('mode','i'),('game_version','i'),('raw_event_count','l'),('cursor_event_count','l'),
('schema_version','s'),('decoder_version','s'),('status','s'),('error_code','s'),('quality_flags','a')])
INDEX_COLUMNS=['','replayHash','beatmapHash','summary','date','playerName','modsReadable','mods','performance-IsFail','performance-Accuracy','performance-Score','performance-300s','performance-100s','performance-50s','performance-Misses','performance-Geki','performance-Katu','performance-MaxCombo','performance-IsFC','beatmap-Artist','beatmap-Title','beatmap-Version','beatmap-Id','beatmap-SetId','beatmap-BPMMin','beatmap-BPMMax','beatmap-HP','beatmap-OD','beatmap-AR','beatmap-CS','beatmap-MaxCombo','beatmap-HitObjects','beatmap-Circles','beatmap-Sliders','beatmap-Spinners','beatmapPlay-BPMMin','beatmapPlay-BPMMax','beatmapPlay-HP','beatmapPlay-OD','beatmapPlay-AR','beatmapPlay-CS','osrReplayUrl']
INDEX_CSV_SCHEMA=StructType([StructField('index_row' if not c else c,StringType(),True) for c in INDEX_COLUMNS])
