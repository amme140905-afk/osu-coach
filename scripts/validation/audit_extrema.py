"""Inspect OSR size extrema and one empty NPY/map without modifying sources."""
import argparse
import ast
import json
import os
from pathlib import Path
import struct

from osr_reference import audit_file


def extrema(directory, extension):
    minimum = maximum = None
    with os.scandir(directory) as entries:
        for entry in entries:
            if not entry.is_file(follow_symlinks=False) or not entry.name.endswith(extension):
                continue
            pair = (entry.stat(follow_symlinks=False).st_size, entry.path)
            if minimum is None or pair < minimum:
                minimum = pair
            if maximum is None or pair > maximum:
                maximum = pair
    return minimum, maximum


def run(root):
    reports = []
    for label, pair in zip(("smallest", "largest"), extrema(root / "replays/osr", ".osr")):
        size, path = pair
        try:
            report = audit_file(Path(path))
            report.pop("replay_native_md5")
            report.pop("beatmap_native_md5")
            report.pop("timestamp_windows_ticks")
            report["status"] = "audited"
            from osrparse import Replay
            try:
                parsed = Replay.from_path(path)
                report["osrparse_status"] = "ok"
                report["osrparse_frames"] = len(parsed.replay_data)
            except Exception as exc:
                report["osrparse_status"] = type(exc).__name__
        except Exception as exc:
            report = {"status": type(exc).__name__, "reason": str(exc), "source_bytes": size}
        report["selection"] = label
        reports.append(report)
    npy_minimum, _ = extrema(root / "replays/npy", ".npy")
    with open(npy_minimum[1], "rb") as stream:
        prefix = stream.read(10)
        if prefix[:6] != b"\x93NUMPY" or prefix[6:8] != b"\x01\x00":
            raise ValueError("expected NPY1.0 bounded header")
        header_size = struct.unpack("<H", prefix[8:10])[0]
        header = ast.literal_eval(stream.read(header_size).decode("latin1"))
    map_minimum, _ = extrema(root / "beatmaps", ".osu")
    return {"schema_version": "extrema_audit_v1", "osr": reports,
            "smallest_npy": {"source_bytes": npy_minimum[0], "header": header},
            "smallest_beatmap": {"source_bytes": map_minimum[0], "empty": map_minimum[0] == 0},
            "limits": "Two OSR, max2MiB source/16MiB decoded each; one NPY header; map metadata only.",
            "limitations": ["Extremes chosen by size; not population sample.", "No NPY column semantics inferred.", "No full replay decoding or training."]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.resolve().is_relative_to(args.root.resolve()):
        parser.error("output must be outside original dataset")
    report = run(args.root)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"osr_status": [r["status"] for r in report["osr"]], "npy": report["smallest_npy"], "map": report["smallest_beatmap"]}))
