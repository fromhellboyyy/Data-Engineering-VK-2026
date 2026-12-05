import json

import config
import stream_config as sc
from common import get_catalog


def main():
    cat = get_catalog()
    silver = cat.load_table(config.SILVER).scan(selected_fields=("vacancy_id", "name", "published_at")).to_arrow().to_pylist()
    bronze = cat.load_table(config.BRONZE).scan(selected_fields=("vacancy_id", "description")).to_arrow().to_pylist()
    desc = {r["vacancy_id"]: r["description"] for r in bronze}

    rows = [
        {
            "vacancy_id": int(r["vacancy_id"]),
            "name": r["name"] or "",
            "description": desc.get(r["vacancy_id"]) or "",
            "published_at": r["published_at"],
        }
        for r in silver
    ]
    rows.sort(key=lambda r: (r["published_at"], r["vacancy_id"]), reverse=True)

    seen = set()
    dedup = []
    for r in rows:
        if r["description"] in seen:
            continue
        seen.add(r["description"])
        dedup.append(r)

    batch = dedup[: sc.BATCH_SIZE]
    sc.BATCH_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(sc.BATCH_FILE, "w", encoding="utf-8") as f:
        for r in batch:
            f.write(json.dumps({"vacancy_id": r["vacancy_id"], "name": r["name"], "description": r["description"],
                                "published_at": r["published_at"].isoformat()}, ensure_ascii=False) + "\n")

    print("вакансий в silver:", len(rows))
    print("после дедупликации по description:", len(dedup), "| удалено дублей:", len(rows) - len(dedup))
    print("отобрано в батч:", len(batch), "| файл:", sc.BATCH_FILE)
    if batch:
        print("самая новая:", batch[0]["published_at"], batch[0]["vacancy_id"], "| самая старая:", batch[-1]["published_at"], batch[-1]["vacancy_id"])
    if len(batch) < sc.BATCH_SIZE:
        print(f"ВНИМАНИЕ: в батче {len(batch)} вакансий, меньше требуемых {sc.BATCH_SIZE}")


if __name__ == "__main__":
    main()
