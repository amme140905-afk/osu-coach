"""Central configuration. Paths are supplied externally, never in domain logic."""
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import shutil
import tomllib

LAYERS = ("bronze", "silver", "gold", "control", "tmp", "models", "reports", "benchmarks")

def load_config(path: str | Path) -> dict:
    config_path = Path(path).expanduser().resolve()
    cfg = tomllib.loads(config_path.read_text())
    required = {"config_version", "paths", "resources", "spark", "processing", "ml"}
    if set(cfg) != required:
        raise ValueError("Expected config sections: " + str(sorted(required)))
    for key in ("input", "output"):
        value = Path(cfg["paths"][key]).expanduser()
        if not value.is_absolute():
            value = config_path.parent / value
        cfg["paths"][key] = str(value.resolve())
    source, output = (Path(cfg["paths"][k]) for k in ("input", "output"))
    if not source.is_dir() or not (source / "index.csv").is_file():
        raise ValueError("Input directory/index.csv must exist")
    if source == output or output.is_relative_to(source) or source.is_relative_to(output):
        raise ValueError("Source and output must be disjoint")
    if not output.is_dir():
        raise ValueError("Output must exist on a mounted, writable storage volume")
    for key in LAYERS:
        cfg["paths"][key] = str(output / key)
    if cfg["spark"].get("scratch_path"):
        scratch = Path(cfg["spark"]["scratch_path"]).expanduser()
        if not scratch.is_absolute():
            scratch = config_path.parent / scratch
        scratch = scratch.resolve()
        if scratch == source or scratch.is_relative_to(source) or source.is_relative_to(scratch):
            raise ValueError("Spark scratch must be outside the original dataset")
        cfg["paths"]["tmp"] = str(scratch)
    proc, ml = cfg["processing"], cfg["ml"]
    for key in ("batch_size", "max_source_bytes", "max_decoded_bytes", "lzma_memory_bytes"):
        if not isinstance(proc[key], int) or proc[key] <= 0:
            raise ValueError("Invalid processing parameter: " + key)
    for key in ("horizon_ms", "history_ms", "max_gap_ms", "label_gap_ms", "max_examples_per_replay"):
        if not isinstance(ml[key], int) or ml[key] <= 0:
            raise ValueError("Invalid ML parameter: " + key)
    if cfg["spark"]["partitions"] < 1:
        raise ValueError("Spark partitions must be positive")
    for key in ("reserve_internal_bytes", "reserve_external_bytes"):
        if cfg["resources"][key] < 0:
            raise ValueError("Negative disk reserve")
        # Compatibility for consumers: resource policy is not a semantic parameter.
        cfg["processing"][key] = cfg["resources"][key]
    semantic = {"version": cfg["config_version"], "ml": ml,
                "limits": {k: proc[k] for k in ("max_source_bytes", "max_decoded_bytes", "lzma_memory_bytes")}}
    cfg["semantic_config_hash"] = hashlib.sha256(json.dumps(semantic, sort_keys=True).encode()).hexdigest()
    cfg["config_path"] = str(config_path)
    return cfg

def ensure_resources(cfg: dict) -> dict:
    """Check reserves before starting jobs; never reclaim user files."""
    external = shutil.disk_usage(cfg["paths"]["output"])
    internal = shutil.disk_usage(Path(__file__).resolve())
    if external.free < cfg["resources"]["reserve_external_bytes"]:
        raise RuntimeError("Insufficient external free space for safety reserve")
    if internal.free < cfg["resources"]["reserve_internal_bytes"]:
        raise RuntimeError("Insufficient internal free space for dependencies/logs reserve")
    for key in LAYERS:
        Path(cfg["paths"][key]).mkdir(parents=True, exist_ok=True)
    return {"external_free_bytes": external.free, "internal_free_bytes": internal.free}
