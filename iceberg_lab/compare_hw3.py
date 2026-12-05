import itertools
import json
import statistics
from collections import Counter

import config
from common import get_catalog

NAMES = {1: "ОДИНОЧНЫЕ НАВЫКИ", 2: "ПАРЫ", 3: "ТРОЙКИ"}


def hw3_salary(sf, st):
    if sf is None and st is None:
        return None
    a = int(sf or 0)
    b = int(st or 0)
    return (a + b) / 2 if b else a


def count_stacks(rows):
    out = {1: Counter(), 2: Counter(), 3: Counter()}
    for r in rows:
        sk = sorted(set(r["skills"] or []))
        for size in (1, 2, 3):
            for combo in itertools.combinations(sk, size):
                out[size][" + ".join(combo)] += 1
    return out


def top10(counter):
    return sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))[:10]


def main():
    cat = get_catalog()
    hw3 = json.loads(config.HW3_RESULTS.read_text(encoding="utf-8"))
    hw3_counts = {1: hw3["singles"], 2: hw3["pairs"], 3: hw3["triples"]}
    sample_ids = {v["id"].replace(".json", "") for v in hw3["vacancy_data"]}

    silver = cat.load_table(config.SILVER).scan(
        selected_fields=("vacancy_id", "skills", "salary_from", "salary_to", "salary_net_rub")).to_arrow().to_pylist()
    gold = cat.load_table(config.GOLD).scan().to_arrow().to_pylist()
    ours = {s: {r["stack"]: r for r in gold if r["stack_size"] == s} for s in (1, 2, 3)}

    print("=== ЧАСТЬ A. ПРОВЕРКА ЛОГИКИ: silver, ограниченный выборкой ДЗ 3 ===")
    sub = [r for r in silver if r["vacancy_id"] in sample_ids]
    print("вакансий в ДЗ 3:", len(hw3["vacancy_data"]), "| из них с зарплатой:", sum(1 for v in hw3["vacancy_data"] if v["salary"] is not None))
    print("вакансий silver из выборки ДЗ 3:", len(sub), "| с зарплатой:", sum(1 for r in sub if r["salary_net_rub"] is not None))
    cs = count_stacks(sub)
    for s in (1, 2, 3):
        h = hw3_counts[s]
        c = cs[s]
        only_h = set(h) - set(c)
        only_c = set(c) - set(h)
        diff = [k for k in h if k in c and h[k] != c[k]]
        same_top = [(k, v) for k, v in top10(Counter(h))] == top10(c)
        print(f"{NAMES[s]}: уникальных ДЗ 3 = {len(h)}, silver(выборка) = {len(c)} | только в ДЗ 3: {len(only_h)}, только в silver: {len(only_c)}, разные счётчики: {len(diff)} | топ-10 совпадает: {'да' if same_top else 'НЕТ'}")

    print("\n=== ЧАСТЬ B. ПОЛНЫЙ НАБОР (gold) И ДЗ 3: ТОП-10 ===")
    print("вакансий в silver (весь набор):", len(silver), "| с зарплатой:", sum(1 for r in silver if r["salary_net_rub"] is not None))
    for s in (1, 2, 3):
        print(f"\n--- {NAMES[s]}: уникальных в gold {len(ours[s])}, в ДЗ 3 {len(hw3_counts[s])} ---")
        o_top = sorted(ours[s].values(), key=lambda r: (-r["vacancies"], r["stack"]))[:10]
        h_top = top10(Counter(hw3_counts[s]))
        print(f"{'#':<3}{'gold (весь набор)':<62}{'ДЗ 3 (выборка 1000)':<55}")
        for i in range(10):
            g = f"{o_top[i]['stack']} : {o_top[i]['vacancies']}" if i < len(o_top) else "-"
            h = f"{h_top[i][0]} : {h_top[i][1]}" if i < len(h_top) else "-"
            print(f"{i + 1:<3}{g[:60]:<62}{h[:53]:<55}")

    print("\n=== ЧАСТЬ C. МЕДИАНЫ топ-10 gold: gold (на руки, порог) и метод ДЗ 3 на тех же данных ===")
    for s in (1, 2, 3):
        print(f"--- {NAMES[s]} ---")
        o_top = sorted(ours[s].values(), key=lambda r: (-r["vacancies"], r["stack"]))[:10]
        for r in o_top:
            parts = set(r["stack"].split(" + "))
            vals = [hw3_salary(x["salary_from"], x["salary_to"]) for x in silver if parts <= set(x["skills"] or [])]
            vals = [v for v in vals if v is not None]
            m3 = round(statistics.median(vals)) if vals else None
            print(f"{r['stack'][:58]:<60} gold: {r['median_salary']} (n={r['vacancies_with_salary']}) | метод ДЗ 3: {m3} (n={len(vals)})")


if __name__ == "__main__":
    main()
