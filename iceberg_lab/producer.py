import json

from confluent_kafka import Producer

import stream_config as sc

NAME = "producer"


def main():
    rows = [json.loads(line) for line in open(sc.BATCH_FILE, encoding="utf-8") if line.strip()]
    p = Producer({"bootstrap.servers": sc.BOOTSTRAP, "enable.idempotence": True})
    delivered = []

    def on_delivery(err, msg):
        if err:
            sc.log(NAME, f"ОШИБКА доставки: {err}")
        else:
            delivered.append((msg.partition(), msg.offset()))

    for r in rows:
        value = {"vacancy_id": r["vacancy_id"], "name": r["name"], "description": r["description"], "sent_at": sc.now_iso()}
        p.produce(sc.TOPIC_VACANCIES, key=str(r["vacancy_id"]), value=json.dumps(value, ensure_ascii=False).encode("utf-8"), on_delivery=on_delivery)
        p.poll(0)
    p.flush()
    sc.log(NAME, f"отправлено в топик {sc.TOPIC_VACANCIES}: {len(delivered)} из {len(rows)}; offsets {delivered[0][1]}..{delivered[-1][1]}")


if __name__ == "__main__":
    main()
