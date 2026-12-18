import json
from functools import reduce

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BooleanType, DoubleType, ListType, LongType, NestedField, StringType, TimestampType,
)
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config
from common import arrow_to_spark, get_catalog, get_spark, recreate_table, spark_to_arrow

SILVER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", StringType(), required=False),
    NestedField(2, "name", StringType(), required=False),
    NestedField(3, "area_name", StringType(), required=False),
    NestedField(4, "employer_id", StringType(), required=False),
    NestedField(5, "published_at", TimestampType(), required=False),
    NestedField(6, "publish_month", StringType(), required=False),
    NestedField(7, "experience", StringType(), required=False),
    NestedField(8, "employment", StringType(), required=False),
    NestedField(9, "schedule", StringType(), required=False),
    NestedField(10, "salary_from", DoubleType(), required=False),
    NestedField(11, "salary_to", DoubleType(), required=False),
    NestedField(12, "salary_gross", BooleanType(), required=False),
    NestedField(13, "salary_currency", StringType(), required=False),
    NestedField(14, "salary_net_rub", DoubleType(), required=False),
    NestedField(15, "skills", ListType(element_id=16, element_type=StringType(), element_required=False), required=False),
    NestedField(17, "skills_count", LongType(), required=False),
)
SILVER_SPEC = PartitionSpec(
    PartitionField(source_id=6, field_id=1000, transform=IdentityTransform(), name="publish_month")
)


def segment_filter(df):
    conds = []
    for col in ("name", "description", "key_skills"):
        low = F.lower(F.coalesce(F.col(col), F.lit("")))
        for kw in config.KEYWORDS:
            conds.append(low.contains(kw))
    return df.filter(reduce(lambda a, b: a | b, conds))


def to_typed(df):
    sf = F.col("salary_from").cast("double")
    st = F.col("salary_to").cast("double")
    mid = F.when(sf.isNotNull() & st.isNotNull(), (sf + st) / 2).otherwise(F.coalesce(sf, st))

    g = F.lower(F.trim(F.col("salary_gross")))
    gross = F.when(g == "true", F.lit(True)).when(g == "false", F.lit(False))

    cur = F.upper(F.trim(F.col("salary_currency")))
    is_rub = cur.isin(*config.RUB_CURRENCIES)
    net = F.when(is_rub & mid.isNotNull(), F.when(gross == F.lit(True), mid * config.NET_FACTOR).otherwise(mid))

    pub = F.trim(F.col("published_at"))
    ts = F.when(pub.rlike("^[0-9]+$"), F.expr("timestamp_millis(cast(published_at as bigint))")).otherwise(F.to_timestamp(pub))

    parsed = F.from_json(F.coalesce(F.col("key_skills"), F.lit("[]")), T.ArrayType(T.StringType()))
    raw_skills = F.coalesce(parsed, F.array().cast("array<string>"))
    cleaned = F.transform(raw_skills, lambda x: F.trim(F.regexp_replace(x, r"[\s ]+", " ")))
    non_empty = F.filter(cleaned, lambda x: x != "")
    skills = F.array_distinct(non_empty)

    return df.select(
        F.trim("vacancy_id").alias("vacancy_id"),
        F.trim("name").alias("name"),
        F.trim("area_name").alias("area_name"),
        F.trim("employer_id").alias("employer_id"),
        ts.alias("published_at"),
        F.date_format(ts, "yyyy-MM").alias("publish_month"),
        F.trim("experience").alias("experience"),
        F.trim("employment").alias("employment"),
        F.trim("schedule").alias("schedule"),
        sf.alias("salary_from"),
        st.alias("salary_to"),
        gross.alias("salary_gross"),
        cur.alias("salary_currency"),
        net.alias("salary_net_raw"),
        mid.alias("salary_mid_any_currency"),
        skills.alias("skills"),
        F.coalesce(F.col("key_skills"), F.lit("")).alias("key_skills_raw"),
    )


def run_quality_checks(typed):
    report = []

    def add(name, why, found, action):
        report.append({"check": name, "why": why, "found": found, "action": action})

    total = typed.count()

    # Проверка 1. Обязательные поля.
    # Без vacancy_id вакансию нельзя идентифицировать и убрать дубли, без названия она бесполезна,
    # а если published_at не распарсился (null), то её нельзя отнести к месяцу-партиции.
    # Ловим пустые строки и мусор в числовом поле даты после приведения типов.
    missing_required = (
        F.col("vacancy_id").isNull() | (F.col("vacancy_id") == "")
        | F.col("name").isNull() | (F.col("name") == "")
        | F.col("published_at").isNull()
    )
    add("required_fields", "vacancy_id, name и published_at обязательны: id нужен для дедупликации, "
        "дата для партиции по месяцу", typed.filter(missing_required).count(), "строки удаляются")

    # Проверка 2. Дата публикации не из будущего и не слишком старая.
    # Будущая дата бывает из-за ошибки выгрузки или неверной единицы времени (секунды вместо миллисекунд
    # даёт 1970 год, лишние три нуля дают год 50000+). Такие значения создали бы мусорные партиции.
    bad_date = F.col("published_at").isNotNull() & (
        (F.col("published_at") > F.current_timestamp()) | (F.col("published_at") < F.lit("2010-01-01").cast("timestamp"))
    )
    add("publish_date_range", "дата публикации должна быть в диапазоне 2010-01-01 .. сейчас: ловим будущие даты "
        "и ошибку единиц времени (секунды/миллисекунды)", typed.filter(bad_date).count(), "строки удаляются")

    # Проверка 3. Уникальность vacancy_id.
    # Одна вакансия могла попасть в выгрузку дважды (повторная публикация, перезапуск парсера).
    # Дубли дважды увеличили бы счётчики вакансий и исказили медианы, поэтому оставляем одну запись на id.
    dup = total - typed.select("vacancy_id").distinct().count()
    add("unique_vacancy_id", "один vacancy_id должен встречаться один раз, иначе счётчики стеков завышены",
        dup, "остаётся запись с самой поздней датой публикации")

    # Проверка 4. Диапазон зарплаты 10 000 .. 2 000 000 рублей на руки.
    # Ловим опечатки (зарплата 100 вместо 100 000, лишние нули) и зарплаты, указанные в тысячах.
    # Такие выбросы сильно сдвигают медиану, поэтому зарплата обнуляется, а вакансия остаётся для подсчёта навыков.
    out_of_range = F.col("salary_net_raw").isNotNull() & (
        (F.col("salary_net_raw") < config.SALARY_MIN) | (F.col("salary_net_raw") > config.SALARY_MAX)
    )
    add("salary_range", f"зарплата на руки в диапазоне {config.SALARY_MIN}..{config.SALARY_MAX} руб.",
        typed.filter(out_of_range).count(), "salary_net_rub = NULL, вакансия остаётся")

    # Проверка 5. salary_from не больше salary_to.
    # Если «от» больше «до», вилка перепутана или введена с ошибкой, середина вилки теряет смысл.
    inverted = F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull() & (F.col("salary_from") > F.col("salary_to"))
    add("salary_from_le_to", "нижняя граница вилки не может быть выше верхней",
        typed.filter(inverted).count(), "salary_net_rub = NULL, вакансия остаётся")

    # Проверка 6. Валюта зарплаты.
    # Курсов валют в данных нет, поэтому сравнивать USD/EUR/KZT с рублями нельзя: это исказило бы медиану.
    # Считаем вакансии с указанной зарплатой не в рублях; их зарплата не используется.
    non_rub = F.col("salary_mid_any_currency").isNotNull() & ~F.col("salary_currency").isin(*config.RUB_CURRENCIES)
    add("salary_currency_rub", "зарплата учитывается только в рублях (RUR/RUB): курсов валют в данных нет",
        typed.filter(non_rub).count(), "salary_net_rub = NULL, вакансия остаётся")

    # Проверка 7. Корректность преобразования навыков.
    # Если в исходной строке навыки есть, а после разбора список пуст, или в списке остались пустые
    # элементы либо пробелы по краям, значит разделитель или очистка отработали неверно.
    # Такие ошибки превратят один и тот же навык в разные ключи стека («SQL» и «SQL »).
    skills_lost = ~F.trim(F.col("key_skills_raw")).isin("", "[]") & (F.size("skills") == 0)
    skills_dirty = F.exists("skills", lambda x: (x == "") | (x != F.trim(x)))
    add("skills_parsing", "непустая строка навыков должна давать непустой список без пустых элементов и пробелов по краям",
        typed.filter(skills_lost | skills_dirty).count(), "только информирование (ожидается 0)")

    # Проверка 8. Вакансии без навыков.
    # Вакансия без навыков не попадёт ни в один стек. Фиксируем долю, чтобы понимать, сколько данных
    # не участвует в расчёте витрины.
    add("has_skills", "вакансии без навыков не попадают в витрину стеков",
        typed.filter(F.size("skills") == 0).count(), "остаются в silver, в gold не участвуют")

    return total, report


def main():
    cat = get_catalog()
    bronze = cat.load_table(config.BRONZE).scan().to_arrow()
    spark = get_spark("silver")

    schema = T.StructType([T.StructField(n, T.StringType(), True) for n in bronze.column_names])
    raw = arrow_to_spark(spark, bronze, schema)
    n_bronze = raw.count()

    seg = segment_filter(raw)
    n_segment = seg.count()

    typed = to_typed(seg).cache()
    n_typed, report = run_quality_checks(typed)

    ok = (
        F.col("vacancy_id").isNotNull() & (F.col("vacancy_id") != "")
        & F.col("name").isNotNull() & (F.col("name") != "")
        & F.col("published_at").isNotNull()
        & (F.col("published_at") <= F.current_timestamp())
        & (F.col("published_at") >= F.lit("2010-01-01").cast("timestamp"))
    )
    valid = typed.filter(ok)
    w = Window.partitionBy("vacancy_id").orderBy(F.col("published_at").desc())
    dedup = valid.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")

    salary_ok = (
        F.col("salary_net_raw").isNotNull()
        & (F.col("salary_net_raw") >= config.SALARY_MIN)
        & (F.col("salary_net_raw") <= config.SALARY_MAX)
        & ~(F.col("salary_from").isNotNull() & F.col("salary_to").isNotNull() & (F.col("salary_from") > F.col("salary_to")))
    )
    silver = dedup.select(
        "vacancy_id", "name", "area_name", "employer_id", "published_at", "publish_month",
        "experience", "employment", "schedule", "salary_from", "salary_to", "salary_gross", "salary_currency",
        F.when(salary_ok, F.col("salary_net_raw")).alias("salary_net_rub"),
        "skills",
        F.size("skills").cast("long").alias("skills_count"),
    ).cache()

    tbl = recreate_table(cat, config.SILVER, SILVER_SCHEMA, SILVER_SPEC)
    tbl.append(spark_to_arrow(silver, tbl))

    n_silver = silver.count()
    n_salary = silver.filter(F.col("salary_net_rub").isNotNull()).count()

    print("=== SILVER ===")
    print("строк в bronze:", n_bronze)
    print("после отбора сегмента C#/.NET:", n_segment)
    print("строк в silver:", n_silver, "| с зарплатой:", n_salary)
    print("\n=== ПРОВЕРКИ КАЧЕСТВА ===")
    for r in report:
        print(f"{r['check']:<22} найдено: {r['found']:>5} | {r['action']}")
    print("\nПартиции (вакансий по месяцу публикации):")
    silver.groupBy("publish_month").count().orderBy("publish_month").show(50, False)
    silver.select("vacancy_id", "publish_month", "salary_net_rub", "skills").show(5, False)

    out = {"bronze_rows": n_bronze, "segment_rows": n_segment, "silver_rows": n_silver,
           "silver_with_salary": n_salary, "checks": report}
    (config.OUT_DIR / "silver_dq_report.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")

    tbl = cat.load_table(config.SILVER)
    print("partition spec:", tbl.spec())
    for t in tbl.scan().plan_files():
        print("data file:", t.file.file_path)


if __name__ == "__main__":
    main()
