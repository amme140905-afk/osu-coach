"""Bounded independent OSR audit; stdlib only, no mutation of input.

This is a discovery reference, not the production decoder. Raw negative times
and coordinates are observations, not automatically corruption. RNG rows do not
contribute to cursor frames or cumulative time. No player identifiers are emitted.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import io
import json
import lzma
import math
from pathlib import Path
import struct


class InvalidReplay(ValueError):
    """Malformed, truncated, or over-budget replay."""


class Reader:
    def __init__(self, data: bytes):
        self.stream = io.BytesIO(data)

    def read(self, size: int) -> bytes:
        value = self.stream.read(size)
        if len(value) != size:
            raise InvalidReplay("truncated field")
        return value

    def number(self, fmt: str) -> int:
        return struct.unpack("<" + fmt, self.read(struct.calcsize("<" + fmt)))[0]

    def string(self) -> str:
        marker = self.number("B")
        if marker == 0:
            return ""
        if marker != 11:
            raise InvalidReplay("invalid string marker")
        length = 0
        for index in range(5):
            byte = self.number("B")
            length |= (byte & 127) << (7 * index)
            if byte < 128:
                try:
                    return self.read(length).decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise InvalidReplay("invalid UTF-8") from exc
        raise InvalidReplay("overlong ULEB128")


def audit_bytes(data: bytes, max_decoded_bytes: int = 16 * 1024 * 1024) -> dict:
    reader = Reader(data)
    mode, version = reader.number("B"), reader.number("i")
    if mode not in range(4):
        raise InvalidReplay("unknown game mode")
    map_md5 = reader.string()
    reader.string()  # Read but do not expose player name.
    replay_md5 = reader.string()
    for _ in range(6):
        reader.number("H")
    reader.number("i")
    reader.number("H")
    reader.number("B")
    mods = reader.number("I")
    reader.string()
    timestamp_windows_ticks = reader.number("q")
    compressed_size = reader.number("i")
    if compressed_size < 0:
        raise InvalidReplay("negative compressed length")
    compressed = reader.read(compressed_size)
    try:
        decoder = lzma.LZMADecompressor(format=lzma.FORMAT_AUTO, memlimit=64 * 1024 * 1024)
        payload = decoder.decompress(compressed, max_length=max_decoded_bytes + 1)
    except lzma.LZMAError as exc:
        raise InvalidReplay("invalid or over-memory LZMA") from exc
    if len(payload) > max_decoded_bytes:
        raise InvalidReplay("decoded payload exceeds limit")
    if not decoder.eof or decoder.unused_data:
        raise InvalidReplay("truncated LZMA or trailing compressed bytes")
    try:
        text = payload.decode("ascii")
    except UnicodeDecodeError as exc:
        raise InvalidReplay("non-ASCII frame payload") from exc
    counts = Counter()
    keys = Counter()
    negative_dt = Counter()
    t_raw = 0
    first = []
    x_min = y_min = math.inf
    x_max = y_max = -math.inf
    seed = None
    tokens = text.rstrip(",").split(",") if text else []
    for record_index, token in enumerate(tokens):
        counts["payload_records"] += 1
        try:
            w, x, y, key = token.split("|")
            dt, x, y, key = int(w), float(x), float(y), int(key)
        except (ValueError, TypeError) as exc:
            raise InvalidReplay("invalid frame fields") from exc
        if dt == -12345 and record_index == len(tokens) - 1:
            counts["rng_records"] += 1
            seed = key
            if x != 0 or y != 0:
                counts["rng_nonzero_xy"] += 1
            continue
        counts["cursor_frames"] += 1
        t_raw += dt
        if record_index < 2 and x == 256 and y == -500:
            counts["initial_marker_rows"] += 1
            counts["initial_marker_dt_sum_ms"] += dt
        if len(first) < 5:
            first.append([dt, x if math.isfinite(x) else None,
                          y if math.isfinite(y) else None, key, t_raw])
        if dt < 0:
            counts["negative_dt"] += 1
            negative_dt[str(dt)] += 1
        if dt == 0:
            counts["zero_dt"] += 1
        if not math.isfinite(x) or not math.isfinite(y):
            counts["nonfinite_xy"] += 1
        else:
            x_min, x_max = min(x_min, x), max(x_max, x)
            y_min, y_max = min(y_min, y), max(y_max, y)
            if not (0 <= x <= 512 and 0 <= y <= 384):
                counts["xy_outside_playfield"] += 1
        keys[str(key)] += 1
        if mode == 0 and (key < 0 or key & ~31):
            counts["unknown_key_bits"] += 1
        if mode == 0 and ((key & 4 and not key & 1) or (key & 8 and not key & 2)):
            counts["keyboard_without_mouse_bit"] += 1
    tail = reader.stream.read()
    # Historical versions can have different trailer lengths: report, do not infer.
    return {
        "source_sha256": hashlib.sha256(data).hexdigest(), "source_bytes": len(data),
        "mode": mode, "game_version": version, "beatmap_native_md5": map_md5,
        "timestamp_windows_ticks": timestamp_windows_ticks,
        "replay_native_md5": replay_md5, "mods_raw": mods,
        "compressed_bytes": compressed_size, "decoded_text_bytes": len(payload),
        "counts": dict(counts), "keys_raw_counts": dict(keys),
        "negative_dt_counts": dict(negative_dt), "raw_time_sum_ms": t_raw,
        "first_frames_dt_x_y_keys_raw_time": first, "rng_seed": seed,
        "xy_minmax": None if x_min == math.inf else [x_min, x_max, y_min, y_max],
        "trailer_bytes": len(tail),
    }


def audit_file(path: Path, max_source_bytes: int = 2 * 1024 * 1024,
               max_decoded_bytes: int = 16 * 1024 * 1024) -> dict:
    with path.open("rb") as stream:
        data = stream.read(max_source_bytes + 1)
    if len(data) > max_source_bytes:
        raise InvalidReplay("source exceeds sample limit")
    return audit_bytes(data, max_decoded_bytes)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=Path, nargs="+")
    parser.add_argument("--max-source-bytes", type=int, default=2 * 1024 * 1024)
    parser.add_argument("--max-decoded-bytes", type=int, default=16 * 1024 * 1024)
    args = parser.parse_args()
    if len(args.paths) > 10 or min(args.max_source_bytes, args.max_decoded_bytes) <= 0:
        parser.error("one to ten files and positive byte limits required")
    for path in args.paths:
        try:
            report = audit_file(path, args.max_source_bytes, args.max_decoded_bytes)
            report["status"] = "audited"
        except (InvalidReplay, OSError) as exc:
            report = {"status": "failed", "error": type(exc).__name__, "reason": str(exc)}
        print(json.dumps(report, allow_nan=False, sort_keys=True))


if __name__ == "__main__":
    main()
