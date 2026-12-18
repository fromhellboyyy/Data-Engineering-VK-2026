import argparse

from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType
from pyspark.sql import functions as F

import config
from common import get_catalog, get_spark, recreate_table, spark_to_arrow

GOLD_SCHEMA = Schema(
    NestedField(1, "stack_size", IntegerType(), required=False),
    NestedField(2, "stack", StringType(), required=False),
    NestedField(3, "vacancies", LongType(), required=False),
    NestedField(4, "vacancies_with_salary", LongType(), required=False),
    NestedField(5, "median_salary", DoubleType(), required=False),
    NestedField(6, "min_vacancies_for_median", IntegerType(), required=False),
)


def read_silver(spark):
    from common import arrow_to_spark
    from pyspark.sql import types as T

    arrow = get_catalog().load_table(config.SILVER).scan().to_arrow()
    schema = T.StructType([
        T.StructField("vacancy_id", T.StringType()),
        T.StructField("publish_month", T.StringType()),
        T.StructField("salary_net_rub", T.DoubleType()),
        T.StructField("skills", T.ArrayType(T.StringType())),
    ])
    return arrow_to_spark(spark, arrow.select([f.name for f in schema.fields]), schema)


def build_gold(silver, min_n):
    v = (
        silver.filter(F.size("skills") > 0)
        .select("vacancy_id", "salary_net_rub", F.array_sort("skills").alias("skills"))
    )
    e = v.select("vacancy_id", F.posexplode("skills").alias("pos", "skill"))
    e1 = e.select("vacancy_id", F.col("pos").alias("p1"), F.col("skill").alias("k1"))
    e2 = e.select("vacancy_id", F.col("pos").alias("p2"), F.col("skill").alias("k2"))
    e3 = e.select("vacancy_id", F.col("pos").alias("p3"), F.col("skill").alias("k3"))

    s1 = e1.select("vacancy_id", F.lit(1).alias("stack_size"), F.col("k1").alias("stack"))
    pairs = e1.join(e2, "vacancy_id").filter(F.col("p1") < F.col("p2"))
    s2 = pairs.select("vacancy_id", F.lit(2).alias("stack_size"), F.concat_ws(" + ", "k1", "k2").alias("stack"))
    triples = pairs.join(e3, "vacancy_id").filter(F.col("p2") < F.col("p3"))
    s3 = triples.select("vacancy_id", F.lit(3).alias("stack_size"), F.concat_ws(" + ", "k1", "k2", "k3").alias("stack"))

    stacks = s1.unionByName(s2).unionByName(s3)
    sal = v.select("vacancy_id", "salary_net_rub")

    agg = (
        stacks.join(sal, "vacancy_id")
        .groupBy("stack_size", "stack")
        .agg(
            F.count("*").alias("vacancies"),
            F.count("salary_net_rub").alias("vacancies_with_salary"),
            F.expr("percentile(salary_net_rub, 0.5)").alias("median_raw"),
        )
    )
    return agg.select(
        F.col("stack_size").cast("int"),
        "stack",
        F.col("vacancies").cast("long"),
        F.col("vacancies_with_salary").cast("long"),
        F.when(F.col("vacancies_with_salary") >= min_n, F.round("median_raw", 2)).alias("median_salary"),
        F.lit(min_n).cast("int").alias("min_vacancies_for_median"),
    )


def show_top(df, n=10):
    for size, title in ((1, "одиночные навыки"), (2, "пары"), (3, "тройки")):
        print(f"\n--- топ-{n}: {title} ---")
        (df.filter(F.col("stack_size") == size)
           .orderBy(F.col("vacancies").desc(), F.col("stack"))
           .select("stack", "vacancies", "vacancies_with_salary", "median_salary")
           .show(n, False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min", type=int, required=True)
    ap.add_argument("--mode", choices=["create", "overwrite"], required=True)
    ap.add_argument("--tag", default=None)
    a = ap.parse_args()

    spark = get_spark("gold")
    cat = get_catalog()
    silver = read_silver(spark)
    gold = build_gold(silver, a.min).cache()

    if a.mode == "create":
        tbl = recreate_table(cat, config.GOLD, GOLD_SCHEMA)
        tbl.append(spark_to_arrow(gold, tbl))
    else:
        tbl = cat.load_table(config.GOLD)
        tbl.overwrite(spark_to_arrow(gold, tbl))

    tbl = cat.load_table(config.GOLD)
    if a.tag:
        tbl.manage_snapshots().create_tag(tbl.current_snapshot().snapshot_id, a.tag).commit()
        tbl = cat.load_table(config.GOLD)

    total = gold.count()
    with_med = gold.filter(F.col("median_salary").isNotNull()).count()
    print(f"=== GOLD | порог медианы: {a.min} вакансий с зарплатой ===")
    print("строк в витрине:", total, "| из них с медианой:", with_med)
    print("по размеру стека:")
    gold.groupBy("stack_size").count().orderBy("stack_size").show()
    show_top(gold)
    print("current snapshot:", tbl.current_snapshot().snapshot_id, "| refs:", list(tbl.metadata.refs.keys()))


if __name__ == "__main__":
    main()
