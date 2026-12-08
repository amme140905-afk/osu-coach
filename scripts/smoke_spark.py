#!/usr/bin/env python3
"""Real Spark + SQL + Parquet + ML smoke; synthetic, no dataset frames read."""
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import argparse
import json
import platform
import subprocess
import time
import uuid
from osu_coach.config import load_config
from osu_coach.runtime import job_lock, make_spark

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--config", required=True); args = ap.parse_args()
    cfg = load_config(args.config)
    with job_lock(cfg):
        spark = make_spark(cfg, threads=1)
        start = time.perf_counter()
        try:
            from pyspark.ml.linalg import Vectors
            from pyspark.ml.regression import LinearRegression, LinearRegressionModel
            from pyspark.sql.types import StructType, StructField, LongType, DoubleType
            schema = StructType([StructField("id", LongType(), False), StructField("value", DoubleType(), False)])
            df = spark.createDataFrame([(i, float(i * 2)) for i in range(20)], schema)
            df.createOrReplaceTempView("smoke")
            assert spark.sql("SELECT count(*) n, sum(value) s FROM smoke").first().asDict() == {"n":20,"s":380.0}
            path = str(Path(cfg["paths"]["reports"]) / ("smoke-" + uuid.uuid4().hex))
            df.coalesce(1).write.mode("error").parquet(path)
            reread = spark.read.parquet(path)
            assert reread.count() == 20
            assert reread.schema.simpleString() == schema.simpleString()
            modeldata = spark.createDataFrame([(float(i * 2 + 1), Vectors.dense([float(i)])) for i in range(20)], ["label", "features"])
            model = LinearRegression(regParam=0.01, maxIter=10).fit(modeldata)
            assert model.transform(modeldata).count() == 20
            model_path = path + "-model"
            model.save(model_path)
            loaded = LinearRegressionModel.load(model_path)
            assert loaded.coefficients == model.coefficients
            assert loaded.intercept == model.intercept
            assert loaded.transform(modeldata).count() == 20
            report = {"status":"PASS", "python": platform.python_version(), "spark": spark.version,
                "java": subprocess.run(["java","-version"],capture_output=True,text=True).stderr.splitlines()[0],
                "master":spark.sparkContext.master,"physical_cluster":False,
                "checks":["Spark Python worker","Spark SQL","typed Parquet roundtrip","Spark MLlib LinearRegression","Spark ML save/load compatibility"],
                "parquet_path":path,"elapsed_seconds":time.perf_counter()-start,
                "spark_local_dir":spark.sparkContext.getConf().get("spark.local.dir")}
            output = Path(cfg["paths"]["reports"]) / "smoke.json"
            output.write_text(json.dumps(report,indent=2)+"\n"); print(json.dumps(report,indent=2))
        finally:
            spark.stop()
if __name__ == "__main__": main()
