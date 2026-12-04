import json
import statistics

import config
from common import get_catalog


def hw3_median(vac, parts):
    vals = [v["salary"] for v in vac if v["salary"] is not None and set(parts) <= set(str(s).strip() for s in v["skills"])]
    return (round(statistics.median(vals)), len(vals)) if vals else (None, 0)


def main():
    hw3 = json.loads(config.HW3_RESULTS.read_text(encoding="utf-8"))
    vac = hw3["vacancy_data"]
    hw3_counts = {1: hw3["singles"], 2: hw3["pairs"], 3: hw3["triples"]}

    rows = get_catalog().load_table(config.GOLD).scan().to_arrow().to_pylist()
    ours = {s: {r["stack"]: r for r in rows if r["stack_size"] == s} for s in (1, 2, 3)}

    print("вакансий в ДЗ 3:", len(vac), "| с зарплатой (ДЗ 3):", sum(1 for v in vac if v["salary"] is not None))
    names = {1: "ОДИНОЧНЫЕ НАВЫКИ", 2: "ПАРЫ", 3: "ТРОЙКИ"}

    for s in (1, 2, 3):
        h, o = hw3_counts[s], ours[s]
        print(f"\n===== {names[s]} =====")
        print("уникальных в ДЗ 3:", len(h), "| в gold:", len(o))
        h_top = sorted(h.items(), key=lambda kv: (-kv[1], kv[0]))[:10]
        o_top = sorted(o.values(), key=lambda r: (-r["vacancies"], r["stack"]))[:10]
        print(f"{'#':<3}{'ДЗ 3':<55}{'gold':<55}совпало")
        for i in range(10):
            hk, hc = h_top[i] if i < len(h_top) else ("-", "")
            ok_, oc = (o_top[i]["stack"], o_top[i]["vacancies"]) if i < len(o_top) else ("-", "")
            print(f"{i + 1:<3}{(hk + ' : ' + str(hc))[:53]:<55}{(ok_ + ' : ' + str(oc))[:53]:<55}{'да' if (hk, hc) == (ok_, oc) else 'НЕТ'}")

        only_h = sorted(set(h) - set(o))
        only_o = sorted(set(o) - set(h))
        diff = sorted(k for k in h if k in o and h[k] != o[k]["vacancies"])
        self_pairs = [k for k in only_h if len(set(k.split(" + "))) < len(k.split(" + "))]
        print("только в ДЗ 3:", len(only_h), "| только в gold:", len(only_o), "| разные счётчики:", len(diff))
        print("из 'только в ДЗ 3' стеков с повтором одного навыка:", len(self_pairs), self_pairs[:5])
        print("примеры только в ДЗ 3:", only_h[:5])
        print("примеры только в gold:", only_o[:5])
        print("примеры разных счётчиков:", [(k, h[k], o[k]["vacancies"]) for k in diff[:5]])

    print("\n===== МЕДИАНЫ топ-10 (ДЗ 3 считалась без порога и без пересчёта на руки) =====")
    for s in (1, 2, 3):
        print(f"--- {names[s]} ---")
        o_top = sorted(ours[s].values(), key=lambda r: (-r["vacancies"], r["stack"]))[:10]
        for r in o_top:
            m3, n3 = hw3_median(vac, r["stack"].split(" + "))
            print(f"{r['stack'][:60]:<62} ДЗ 3: {m3} (n={n3}) | gold: {r['median_salary']} (n={r['vacancies_with_salary']})")


if __name__ == "__main__":
    main()
