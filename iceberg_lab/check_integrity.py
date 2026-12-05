import csv
import json
from collections import Counter
from datetime import datetime

import stream_config as sc
from common import get_catalog

GRADES = {"junior", "middle", "senior", "lead", "unknown"}
FORMATS = {"офис", "гибрид", "удалённо", "не указано"}
COLS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def main():
    sent = [json.loads(line)["vacancy_id"] for line in open(sc.BATCH_FILE, encoding="utf-8") if line.strip()]
    rows = get_catalog().load_table(sc.ANSWERS_TABLE).scan().to_arrow().to_pylist()
    ids = [r["vacancy_id"] for r in rows]
    dup = [k for k, c in Counter(ids).items() if c > 1]

    print("отправлено в топик vacancies:", len(sent))
    print("строк в таблице", sc.ANSWERS_TABLE + ":", len(rows), "| уникальных vacancy_id:", len(set(ids)))
    print("дублей по vacancy_id:", len(dup), dup[:10])
    print("потеряно (отправлено, но нет в таблице):", sorted(set(sent) - set(ids))[:10], "| всего:", len(set(sent) - set(ids)))
    print("лишних (есть в таблице, не отправлялись):", len(set(ids) - set(sent)))
    print("недопустимых значений grade:", sum(1 for r in rows if r["grade"] not in GRADES),
          "| work_format:", sum(1 for r in rows if r["work_format"] not in FORMATS))
    print("распределение grade:", dict(Counter(r["grade"] for r in rows)))
    print("распределение work_format:", dict(Counter(r["work_format"] for r in rows)))

    rows.sort(key=lambda r: r["vacancy_id"])
    out = sc.BATCH_FILE.parent / "answers.csv"
    with open(out, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        for r in rows:
            w.writerow({c: r[c] for c in COLS})
    print("файл ответов выгружен:", out)

    times = sorted(datetime.strptime(r["answered_at"], "%Y-%m-%dT%H:%M:%S") for r in rows)
    if len(times) > 1:
        gaps = [(times[i] - times[i - 1]).total_seconds() for i in range(1, len(times))]
        active = sum(g for g in gaps if g <= 30)
        downtime = [(times[i - 1].isoformat(), times[i].isoformat(), g) for i, g in enumerate(gaps, start=1) if g > 30]
        total_min = (times[-1] - times[0]).total_seconds() / 60
        print(f"\nпервый ответ: {times[0]} | последний: {times[-1]} | всего минут: {total_min:.1f}")
        print(f"средняя скорость по активному времени (паузы >30 с исключены): {(len(times) - 1) / active * 60:.1f} вакансий/мин")
        print(f"средняя скорость по всему интервалу: {(len(times) - 1) / (total_min * 60) * 60:.1f} вакансий/мин")
        print("простои (>30 с):", downtime)
        per_min = Counter(t.strftime("%H:%M") for t in times)
        print("ответов по минутам:", dict(sorted(per_min.items())))


if __name__ == "__main__":
    main()
