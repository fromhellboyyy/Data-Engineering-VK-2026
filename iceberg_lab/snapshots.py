import sys

from pyspark.sql import functions as F
from pyspark.sql import types as T

import config
from common import arrow_to_spark, get_catalog, get_spark

TAG = sys.argv[1] if len(sys.argv) > 1 else "hw3"

GOLD_SPARK = T.StructType([
    T.StructField("stack_size", T.IntegerType()),
    T.StructField("stack", T.StringType()),
    T.StructField("vacancies", T.LongType()),
    T.StructField("vacancies_with_salary", T.LongType()),
    T.StructField("median_salary", T.DoubleType()),
    T.StructField("min_vacancies_for_median", T.IntegerType()),
])


def main():
    cat = get_catalog()
    tbl = cat.load_table(config.GOLD)

    print("=== ИСТОРИЯ СНАПШОТОВ", config.GOLD, "===")
    for r in tbl.inspect.snapshots().to_pylist():
        print(r["committed_at"], "| snapshot_id:", r["snapshot_id"], "| parent:", r["parent_id"], "| op:", r["operation"])
        print("    summary:", r["summary"])
    print("\nметки/ветки (refs):")
    for name, ref in tbl.metadata.refs.items():
        print(" ", name, "->", ref.snapshot_id, ref.snapshot_ref_type)
    print("\nhistory:", [(h.snapshot_id, h.timestamp_ms) for h in tbl.history()])

    old_snap = tbl.snapshot_by_name(TAG)
    cur_snap = tbl.current_snapshot()
    print(f"\nметка '{TAG}' -> snapshot {old_snap.snapshot_id}; текущий -> snapshot {cur_snap.snapshot_id}")

    old_arrow = tbl.scan(snapshot_id=old_snap.snapshot_id).to_arrow()
    new_arrow = tbl.scan(snapshot_id=cur_snap.snapshot_id).to_arrow()

    spark = get_spark("snapshots")
    old = arrow_to_spark(spark, old_arrow, GOLD_SPARK).alias("o")
    new = arrow_to_spark(spark, new_arrow, GOLD_SPARK).alias("n")

    print(f"\nстрок: версия '{TAG}' = {old.count()}, новая = {new.count()}")
    print(f"с медианой: версия '{TAG}' = {old.filter(F.col('median_salary').isNotNull()).count()}, "
          f"новая = {new.filter(F.col('median_salary').isNotNull()).count()}")
    print("порог в версии:", old.select("min_vacancies_for_median").first()[0], "-> в новой:", new.select("min_vacancies_for_median").first()[0])

    j = old.join(new, ["stack_size", "stack"], "full_outer")
    changed = j.filter(~F.col("o.median_salary").eqNullSafe(F.col("n.median_salary")))
    print("стеков, у которых изменилась медиана:", changed.count())
    print("\nпоявившиеся/изменившиеся медианы (по числу вакансий):")
    (changed.select("stack_size", "stack", F.col("n.vacancies").alias("vacancies"),
                    F.col("n.vacancies_with_salary").alias("with_salary"),
                    F.col("o.median_salary").alias(f"median_{TAG}"), F.col("n.median_salary").alias("median_new"))
            .orderBy(F.col("vacancies").desc(), "stack").show(20, False))

    print(f"\nтоп-10 пар: версия '{TAG}' и новая")
    for label, df in ((TAG, old), ("new", new)):
        print("версия:", label)
        (df.filter(F.col("stack_size") == 2).orderBy(F.col("vacancies").desc(), "stack")
           .select("stack", "vacancies", "vacancies_with_salary", "median_salary").show(10, False))


if __name__ == "__main__":
    main()
