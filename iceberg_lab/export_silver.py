import csv
import json
from collections import Counter

import config
from common import get_catalog

cat = get_catalog()
silver = cat.load_table(config.SILVER).scan().to_arrow().to_pylist()
bronze = cat.load_table(config.BRONZE).scan(selected_fields=("vacancy_id", "description")).to_arrow().to_pylist()
desc = {int(r["vacancy_id"]): r["description"] for r in bronze}

cols = list(silver[0].keys()) + ["description"]
out = config.OUT_DIR / "silver_segment.csv"
with open(out, "w", encoding="utf-8", newline="") as f:
    w = csv.DictWriter(f, fieldnames=cols)
    w.writeheader()
    for r in silver:
        row = dict(r)
        row["skills"] = json.dumps(list(r["skills"]), ensure_ascii=False) if r.get("skills") is not None else "[]"
        row["description"] = desc.get(int(r["vacancy_id"])) or ""
        w.writerow(row)

print("выгружено вакансий:", len(silver), "| колонок:", len(cols), "| файл:", out)
print(cols)
print("schedule:", dict(Counter(r["schedule"] for r in silver)))
print("experience:", dict(Counter(r["experience"] for r in silver)))