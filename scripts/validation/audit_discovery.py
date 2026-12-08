"""Cross-check five discovery samples with an independent bounded OSR parser.

Read only first 1,000 CSV rows, at most five OSR and five maps (<=2 MiB each).
Reports only row locators, counters and booleans; does not publish source hashes.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re

from osr_reference import audit_file


def run(root: Path, sample_report: Path) -> dict:
    samples = json.loads(sample_report.read_text())["samples"]
    chosen = []
    # Purposeful coverage includes DT, HT and negative decoded dt, where available.
    for predicate in (lambda s: True, lambda s: s.get("mods", 0) & 64,
                      lambda s: s.get("mods", 0) & 256,
                      lambda s: s.get("dt_negative", 0), lambda s: s.get("mods", 0) & 16):
        for sample in samples:
            if predicate(sample) and sample not in chosen:
                chosen.append(sample)
                break
    selected = {s["row_number_zero_based"]: s for s in chosen}
    results = []
    with (root / "index.csv").open(newline="", encoding="utf-8-sig") as stream:
        for index, row in enumerate(csv.DictReader(stream)):
            if index >= 1000:
                break
            if index not in selected:
                continue
            sample = selected[index]
            if not all(re.fullmatch(r"[0-9a-fA-F]{32}", row[key]) for key in ("replayHash", "beatmapHash")):
                raise ValueError("invalid hash locator")
            replay_path = root / "replays/osr" / (row["replayHash"] + ".osr")
            report = audit_file(replay_path)
            raw_count = report["counts"].get("cursor_frames", 0)
            markers = report["counts"].get("initial_marker_rows", 0)
            # Native header MD5 is not the file content MD5 used by this index.
            content = replay_path.read_bytes()
            beatmap = root / "beatmaps" / (row["beatmapHash"] + ".osu")
            with beatmap.open("rb") as map_stream:
                map_data = map_stream.read(2 * 1024 * 1024 + 1)
            if len(map_data) > 2 * 1024 * 1024:
                raise ValueError("sample beatmap exceeds limit")
            checks = {
                "file_content_md5_matches_index": hashlib.md5(content).hexdigest() == row["replayHash"],
                "header_map_hash_matches_index": report["beatmap_native_md5"] == row["beatmapHash"],
                "map_content_md5_matches_index": hashlib.md5(map_data).hexdigest() == row["beatmapHash"],
                "mods_match_index_and_sample": report["mods_raw"] == int(row["mods"]) == sample["mods"],
                "mods_match_decoder_sample": report["mods_raw"] == sample["mods"],
                "raw_count_matches_sample": report["counts"]["payload_records"] == sample["raw_event_count_including_special"],
                "parsed_count_reconciles": raw_count - markers == sample["decoded_frames"],
                "raw_time_matches_sample": report["raw_time_sum_ms"] == sample["sum_raw_non_rng_dt_ms"],
                "parsed_time_offset_reconciles": report["raw_time_sum_ms"] - report["counts"].get("initial_marker_dt_sum_ms", 0) == sample["sum_decoded_dt_ms"],
                "rng_presence_matches_sample": (report["rng_seed"] is not None) == sample["rng_seed_present"],
            }
            results.append({
                "row_number_zero_based": index, "checks": checks,
                "all_checks_pass": all(checks.values()),
                "header_replay_md5_equals_index": report["replay_native_md5"] == row["replayHash"],
                "raw_non_rng_frames": raw_count, "initial_markers": markers,
                "raw_time_sum_ms": report["raw_time_sum_ms"],
                "initial_marker_offset_ms": report["counts"].get("initial_marker_dt_sum_ms", 0),
                "raw_negative_dt_count": report["counts"].get("negative_dt", 0),
                "raw_zero_dt_count": report["counts"].get("zero_dt", 0),
                "raw_outside_playfield_count": report["counts"].get("xy_outside_playfield", 0),
                "keyboard_without_mouse_bit_count": report["counts"].get("keyboard_without_mouse_bit", 0),
                "unknown_key_bits_count": report["counts"].get("unknown_key_bits", 0),
                "mode": report["mode"], "mods_raw": report["mods_raw"],
                "source_bytes": report["source_bytes"], "map_bytes": len(map_data),
                "source_content_sha256": report["source_sha256"],
                "timestamp_windows_ticks": report["timestamp_windows_ticks"],
            })
    integrity_ok = len(results) == len(selected) and all(
        value for result in results for key, value in result["checks"].items()
        if key != "mods_match_index_and_sample")
    metadata_ok = all(result["checks"]["mods_match_index_and_sample"] for result in results)
    return {"schema_version": "independent_audit_v1", "all_decoder_integrity_checks_pass": integrity_ok,
            "all_metadata_consistent": metadata_ok, "samples": results,
            "limits": {"index_rows_max": 1000, "replays_max": 5, "source_bytes_per_file_max": 2097152, "decoded_bytes_per_file_max": 16777216, "lzma_memory_bytes_max": 67108864},
            "limitations": ["Purposeful sample, no population integrity claim.", "No full filename inventory or index uniqueness audit.", "Raw time sum is preserved, not claimed to be verified beatmap time.", "Header timestamp is Windows ticks, not the frame timeline.", "Maps validated by bytes/hash only; hitobject semantics not validated."]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--sample-report", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.resolve().is_relative_to(args.root.resolve()):
        parser.error("output must be outside original dataset")
    report = run(args.root, args.sample_report)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"all_decoder_integrity_checks_pass": report["all_decoder_integrity_checks_pass"],
        "all_metadata_consistent": report["all_metadata_consistent"], "samples": len(report["samples"])}))
    raise SystemExit(0 if report["all_decoder_integrity_checks_pass"] else 1)
