import json

import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from common import get_catalog
import stream_config as sc

NAME = "sink"

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)
FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def main():
    cat = get_catalog()
    cat.create_namespace_if_not_exists(sc.ANSWERS_TABLE.split(".")[0])
    tbl = cat.create_table_if_not_exists(sc.ANSWERS_TABLE, schema=SCHEMA, properties={"write.format.default": "parquet"})
    seen = set(tbl.scan(selected_fields=("vacancy_id",)).to_arrow().column("vacancy_id").to_pylist())
    sc.log(NAME, f"таблица {sc.ANSWERS_TABLE}: уже записано {len(seen)} ответов")

    consumer = Consumer({
        "bootstrap.servers": sc.BOOTSTRAP,
        "group.id": sc.GROUP_SINK,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([sc.TOPIC_ANSWERS])
    written = 0
    skipped = 0
    while True:
        msgs = consumer.consume(num_messages=10, timeout=5.0)
        if not msgs:
            continue
        rows = []
        for m in msgs:
            if m.error():
                sc.log(NAME, f"ошибка consumer: {m.error()}")
                continue
            try:
                v = json.loads(m.value().decode("utf-8"))
                row = {k: v[k] for k in FIELDS}
                row["vacancy_id"] = int(row["vacancy_id"])
            except Exception as e:
                sc.log(NAME, f"битое сообщение offset={m.offset()} пропущено: {e}")
                continue
            if row["vacancy_id"] in seen:
                skipped += 1
                sc.log(NAME, f"дубль vacancy_id={row['vacancy_id']} (offset={m.offset()}) не записан")
                continue
            seen.add(row["vacancy_id"])
            rows.append(row)
        if rows:
            tbl.append(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(tbl.schema())))
            written += len(rows)
            sc.log(NAME, f"записано в Iceberg {len(rows)} строк (всего за запуск {written}, пропущено дублей {skipped}); в таблице {len(seen)}")
        consumer.commit(asynchronous=False)


if __name__ == "__main__":
    main()
