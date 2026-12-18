import contextlib
import io
import json
import os
import time
import urllib.request

import pyarrow as pa
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from gold import read_silver

OUT = config.OUT_DIR
KEEP_SEC = int(os.getenv("KEEP_SEC", "900"))


def get_spark_ui():
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("rk1_pairs")
        .config("spark.driver.memory", os.getenv("SPARK_MEM", "4g"))
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def build_pairs(silver, min_n):
    v = (
        silver.filter(F.size("skills") > 0)
        .select("vacancy_id", "salary_net_rub", F.array_sort("skills").alias("skills"))
    )
    e = v.select("vacancy_id", F.posexplode("skills").alias("pos", "skill"))
    e1 = e.select("vacancy_id", F.col("pos").alias("p1"), F.col("skill").alias("k1"))
    e2 = e.select("vacancy_id", F.col("pos").alias("p2"), F.col("skill").alias("k2"))

    pairs = e1.join(e2, "vacancy_id").filter(F.col("p1") < F.col("p2"))
    s2 = pairs.select("vacancy_id", F.lit(2).alias("stack_size"), F.concat_ws(" + ", "k1", "k2").alias("stack"))
    sal = v.select("vacancy_id", "salary_net_rub")

    agg = (
        s2.join(sal, "vacancy_id")
        .groupBy("stack_size", "stack")
        .agg(
            F.count("*").alias("vacancies"),
            F.count("salary_net_rub").alias("vacancies_with_salary"),
            F.expr("percentile(salary_net_rub, 0.5)").alias("median_raw"),
        )
    )
    return agg.select(
        "stack_size",
        "stack",
        F.col("vacancies").cast("long"),
        F.col("vacancies_with_salary").cast("long"),
        F.when(F.col("vacancies_with_salary") >= min_n, F.round("median_raw", 2)).alias("median_salary"),
    )


def plan_text(df, mode):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def to_arrow(df):
    if hasattr(df, "toArrow"):
        return df.toArrow(), "DataFrame.toArrow()"
    rows = [r.asDict(recursive=True) for r in df.collect()]
    return pa.Table.from_pylist(rows), "collect() + pa.Table.from_pylist (в PySpark 3.5 нет DataFrame.toArrow)"


def rest(path):
    with urllib.request.urlopen("http://localhost:4040/api/v1" + path, timeout=10) as r:
        return json.load(r)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    spark = get_spark_ui()
    silver = read_silver(spark)
    pairs = build_pairs(silver, 10)

    formatted = plan_text(pairs, "formatted")
    extended = plan_text(pairs, "extended")
    (OUT / "rk1_plan_formatted.txt").write_text(formatted, encoding="utf-8")
    (OUT / "rk1_plan_extended.txt").write_text(extended, encoding="utf-8")
    print("=== ФИЗИЧЕСКИЙ ПЛАН (formatted), получен ДО выполнения ===")
    print(formatted)
    print("=== РАСШИРЕННЫЙ ПЛАН (extended) ===")
    print(extended)

    jobs_before = len(rest(f"/applications/{spark.sparkContext.applicationId}/jobs"))
    print("заданий (jobs) в Spark UI до toArrow:", jobs_before)

    t0 = time.time()
    table, how = to_arrow(pairs)
    print(f"\n=== вычисление запущено: {how} ===")
    print("строк в таблице:", table.num_rows, "| время, с:", round(time.time() - t0, 1))

    app = spark.sparkContext.applicationId
    jobs = rest(f"/applications/{app}/jobs")
    stages = rest(f"/applications/{app}/stages")
    info = {
        "application_id": app,
        "jobs": [{"jobId": j["jobId"], "name": j["name"], "status": j["status"], "stageIds": j["stageIds"],
                  "numTasks": j["numTasks"]} for j in jobs],
        "stages": [{"stageId": s["stageId"], "name": s["name"], "status": s["status"], "numTasks": s["numTasks"],
                    "inputBytes": s["inputBytes"], "shuffleReadBytes": s["shuffleReadBytes"],
                    "shuffleWriteBytes": s["shuffleWriteBytes"], "rddIds": s.get("rddIds")} for s in stages],
    }
    (OUT / "rk1_stages.json").write_text(json.dumps(info, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n=== ЗАДАНИЯ И СТАДИИ (Spark REST API) ===")
    for j in info["jobs"]:
        print("job", j["jobId"], "|", j["name"], "|", j["status"], "| стадии:", j["stageIds"])
    for s in sorted(info["stages"], key=lambda x: x["stageId"]):
        print("stage", s["stageId"], "|", s["name"][:70], "|", s["status"], "| задач:", s["numTasks"],
              "| shuffle read:", s["shuffleReadBytes"], "| shuffle write:", s["shuffleWriteBytes"])

    print(f"\nSpark UI доступен на http://localhost:4040 ещё {KEEP_SEC} с (Jobs -> задание -> DAG Visualization). Завершить: Ctrl+C")
    try:
        time.sleep(KEEP_SEC)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
