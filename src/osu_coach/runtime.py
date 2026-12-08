"""A single local Spark session, bounded threads, external scratch and job lock."""
from __future__ import annotations
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import re
import sys
from osu_coach.config import ensure_resources

@contextmanager
def job_lock(cfg: dict):
    ensure_resources(cfg)
    with (Path(cfg["paths"]["control"]) / "job.lock").open("a+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another project job already holds the lock") from exc
        try:
            yield
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)

def make_spark(cfg: dict, threads: int | None = None):
    from pyspark.sql import SparkSession
    ensure_resources(cfg)
    master = f"local[{threads}]" if threads else cfg["spark"]["master"]
    if not re.fullmatch(r"local\[[1-4]\]", master):
        raise ValueError("Only explicit local[1] to local[4] permitted")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Ignore unrelated machine Hadoop configuration (may point to an offline HDFS).
    os.environ.pop("HADOOP_CONF_DIR", None)
    os.environ.pop("YARN_CONF_DIR", None)
    os.environ["OPENBLAS_NUM_THREADS"] = "1"
    os.environ["OMP_NUM_THREADS"] = "1"
    src = str(Path(__file__).resolve().parents[1])
    os.environ["PYTHONPATH"] = src + os.pathsep + os.environ.get("PYTHONPATH", "")
    session = (SparkSession.builder.appName("osu-coach-v0.1-local").master(master)
        .config("spark.local.dir", cfg["paths"]["tmp"])
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
        .config("spark.sql.warehouse.dir", str(Path(cfg["paths"]["tmp"]) / "warehouse"))
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["partitions"]))
        .config("spark.default.parallelism", str(threads or cfg["spark"]["partitions"]))
        .config("spark.driver.memory", cfg["spark"]["driver_memory"])
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate())
    # Keep LocalFileSystem compatibility with Spark ML model loading while
    # bypassing CRC sidecars that stalled on the external NTFS volume. Project
    # commit manifests independently verify SHA-256 for published Parquet.
    context = session.sparkContext
    local_fs = context._jvm.org.apache.hadoop.fs.FileSystem.getLocal(context._jsc.hadoopConfiguration())
    local_fs.setVerifyChecksum(False)
    local_fs.setWriteChecksum(False)
    context.setLogLevel("ERROR")
    return session
