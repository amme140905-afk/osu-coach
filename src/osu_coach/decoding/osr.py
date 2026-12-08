"""Bounded legacy OSR adapter, independent of Spark; preserves all raw events."""
from pathlib import Path
import hashlib
import lzma
import math
import struct
from osrparse import Replay

SCHEMA_VERSION = '1.0.0'
DECODER_VERSION = 'osrparse7.0.1+raw-v1.1'


def _payload(data: bytes, cap: int, memory_limit: int) -> bytes:
    pos = 5
    def string_end(pos):
        marker = data[pos]; pos += 1
        if marker == 0: return pos
        if marker != 11: raise ValueError('invalid_osr_string')
        length = shift = 0
        while True:
            value = data[pos]; pos += 1; length |= (value & 127) << shift; shift += 7
            if shift > 63: raise ValueError('invalid_osr_string_length')
            if not value & 128: break
        if pos + length > len(data): raise ValueError('truncated_osr_string')
        return pos + length
    for _ in range(3): pos = string_end(pos)
    pos += 23; pos = string_end(pos); pos += 8
    size = struct.unpack_from('<I', data, pos)[0]; pos += 4
    if pos + size > len(data): raise ValueError('truncated_osr_payload')
    stream = lzma.LZMADecompressor(memlimit=memory_limit)
    payload = stream.decompress(data[pos:pos+size], max_length=cap+1)
    if len(payload) > cap or not stream.eof: raise ValueError('decoded_bytes_limit')
    if stream.unused_data: raise ValueError('trailing_lzma_data')
    return payload


def decode_replay(path, *, index_mods=None, index_replay_hash=None,
                  index_beatmap_hash=None, max_source_bytes=2097152,
                  max_decoded_bytes=33554432, lzma_memory_bytes=67108864):
    """Return metadata and every raw event. RNG seed never advances the clock.

    Initialization deltas DO advance raw time. Negative/zero deltas and cursor
    positions outside nominal playfield survive, flagged rather than repaired.
    Source/header/index identifiers remain distinct. No player fields returned.
    """
    source = Path(path)
    if source.stat().st_size > max_source_bytes: raise ValueError('source_bytes_limit')
    with source.open('rb') as handle: data = handle.read(max_source_bytes + 1)
    if len(data) > max_source_bytes: raise ValueError('source_bytes_limit')
    raw = _payload(data, max_decoded_bytes, lzma_memory_bytes)
    replay = Replay.from_string(data)
    if replay.mode.value != 0: raise ValueError('unsupported_game_mode')
    replay_id = hashlib.sha256(data).hexdigest(); md5 = hashlib.md5(data).hexdigest()
    raw_events = raw.decode('ascii').rstrip(',').split(',')
    frames = []; raw_clock = decoder_clock = decoder_index = 0
    for ordinal, item in enumerate(raw_events):
        parts = item.split('|')
        if len(parts) != 4: raise ValueError('invalid_raw_event')
        dt, x, y, keys = int(parts[0]), float(parts[1]), float(parts[2]), int(parts[3])
        if not (-2**63 <= dt < 2**63 and -2**63 <= keys < 2**63): raise ValueError('raw_int64_out_of_range')
        if ordinal >= 2**31: raise ValueError('raw_int32_out_of_range')
        kind = 'rng_seed' if dt == -12345 and ordinal == len(raw_events)-1 else ('initial_marker' if ordinal < 2 and x == 256 and y == -500 else 'cursor')
        flags = []
        if kind != 'rng_seed': raw_clock += dt
        if not -2**63 <= raw_clock < 2**63: raise ValueError('raw_int64_out_of_range')
        if kind == 'cursor':
            decoder_clock += dt
            if not -2**63 <= decoder_clock < 2**63: raise ValueError('raw_int64_out_of_range')
            if not -2**63 <= raw_clock-decoder_clock < 2**63: raise ValueError('raw_int64_out_of_range')
            event_index = decoder_index; decoder_index += 1
            if dt < 0: flags.append('negative_dt')
            if dt == 0: flags.append('zero_dt')
            if not(math.isfinite(x) and math.isfinite(y)): flags.append('nonfinite_xy')
            elif not(0 <= x <= 512 and 0 <= y <= 384): flags.append('outside_playfield')
            if keys & ~31: flags.append('unknown_key_bits')
        else: event_index = None
        frames.append(dict(replay_id=replay_id,raw_event_index=ordinal,decoder_event_index=event_index,
            dt_raw_ms=dt,t_raw_replay_ms=raw_clock if kind!='rng_seed' else None,
            t_decoder_ms=decoder_clock if kind=='cursor' else None,
            decoder_clock_offset_ms=raw_clock-decoder_clock if kind=='cursor' else None,
            x_raw=x,y_raw=y,keys_raw=keys,frame_kind=kind,mods_raw=replay.mods.value,
            quality_flags=flags,schema_version=SCHEMA_VERSION,decoder_version=DECODER_VERSION))
    if decoder_index != len(replay.replay_data): raise ValueError('decoder_raw_count_mismatch')
    metadata = dict(replay_id=replay_id,source_relative_path=None,source_bytes=len(data),source_md5=md5,
        index_replay_hash=index_replay_hash,header_replay_hash=replay.replay_hash,
        index_beatmap_hash=index_beatmap_hash,header_beatmap_hash=replay.beatmap_hash,
        mods_index=index_mods,mods_raw=replay.mods.value,mode=replay.mode.value,game_version=replay.game_version,
        raw_event_count=len(frames),cursor_event_count=decoder_index,
        schema_version=SCHEMA_VERSION,decoder_version=DECODER_VERSION,status='ok',error_code=None,
        quality_flags=([ 'index_source_md5_mismatch'] if index_replay_hash and index_replay_hash!=md5 else [])+
            (['index_beatmap_hash_mismatch'] if index_beatmap_hash and index_beatmap_hash!=replay.beatmap_hash else [])+
            (['index_mods_mismatch'] if index_mods is not None and index_mods!=replay.mods.value else []))
    return {'replay':metadata,'frames':frames}
