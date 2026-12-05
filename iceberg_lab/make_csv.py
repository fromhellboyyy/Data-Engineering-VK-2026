import csv
import json

import config

COLUMNS = [
    "vacancy_id", "name", "area_name", "employer_id", "published_at",
    "salary_from", "salary_to", "salary_gross", "salary_currency",
    "experience", "employment", "schedule", "professional_roles",
    "key_skills", "description",
]


def s(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return str(v).lower()
    return str(v)


def flatten(d):
    sal = d.get("salary") or {}
    return {
        "vacancy_id": s(d.get("vacancy_id")),
        "name": s(d.get("name")),
        "area_name": s((d.get("area") or {}).get("name")),
        "employer_id": s(d.get("employer_id")),
        "published_at": s(d.get("published_at")),
        "salary_from": s(sal.get("from")),
        "salary_to": s(sal.get("to")),
        "salary_gross": s(sal.get("gross")),
        "salary_currency": s(sal.get("currency")),
        "experience": s((d.get("experience") or {}).get("id")),
        "employment": s((d.get("employment") or {}).get("id")),
        "schedule": s((d.get("schedule") or {}).get("id")),
        "professional_roles": "; ".join(s(r.get("name")) for r in (d.get("professional_roles") or [])),
        "key_skills": json.dumps([s(k) for k in (d.get("key_skills") or [])], ensure_ascii=False),
        "description": s(d.get("description")),
    }


def main():
    files = sorted(config.JSON_DIR.glob("*.json"))
    config.CSV_PATH.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with open(config.CSV_PATH, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        w.writeheader()
        for p in files:
            try:
                d = json.loads(p.read_text(encoding="utf-8"))
            except Exception as e:
                print("пропущен", p.name, e)
                continue
            w.writerow(flatten(d))
            n += 1
    print(f"JSON-файлов найдено: {len(files)}, строк в CSV: {n}")
    print("CSV:", config.CSV_PATH)


if __name__ == "__main__":
    main()