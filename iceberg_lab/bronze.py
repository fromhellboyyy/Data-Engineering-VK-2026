import csv

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType

import config
from common import get_catalog, recreate_table


def read_csv_as_strings(path):
    csv.field_size_limit(2**31 - 1)
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        cols = list(reader.fieldnames)
        data = {c: [] for c in cols}
        for row in reader:
            for c in cols:
                v = row[c]
                data[c].append(v if v != "" else None)
    return cols, data


def main():
    cols, data = read_csv_as_strings(config.CSV_PATH)
    cols_all = cols + ["_source_file"]
    data["_source_file"] = [config.CSV_PATH.name] * len(data[cols[0]])

    schema = Schema(*[NestedField(i + 1, c, StringType(), required=False) for i, c in enumerate(cols_all)])
    cat = get_catalog()
    tbl = recreate_table(cat, config.BRONZE, schema)

    from pyiceberg.io.pyarrow import schema_to_pyarrow

    arrow_schema = schema_to_pyarrow(tbl.schema())
    arrow_table = pa.Table.from_pydict({c: data[c] for c in cols_all}, schema=arrow_schema)
    tbl.append(arrow_table)

    tbl = cat.load_table(config.BRONZE)
    print("Таблица:", config.BRONZE)
    print("Колонки и типы:", [(f.name, str(f.field_type)) for f in tbl.schema().fields])
    print("Строк в bronze:", tbl.scan().to_arrow().num_rows)
    print("Формат файлов:", tbl.properties.get("write.format.default"))
    for t in tbl.scan().plan_files():
        print("data file:", t.file.file_path, "|", t.file.file_format, "|", t.file.record_count, "строк")
    print("Снапшот:", tbl.current_snapshot().snapshot_id)


if __name__ == "__main__":
    main()
