import json
import time

from confluent_kafka import Consumer, Producer

import rules
import stream_config as sc

NAME = "decision_service"


def main():
    consumer = Consumer({
        "bootstrap.servers": sc.BOOTSTRAP,
        "group.id": sc.GROUP_DECISION,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": sc.BOOTSTRAP, "enable.idempotence": True})

    def on_assign(c, partitions):
        for p in c.committed(partitions, timeout=10):
            where = "нет сохранённого offset, чтение с начала топика" if p.offset < 0 else f"продолжаю с offset {p.offset}"
            sc.log(NAME, f"ASSIGN topic={p.topic} partition={p.partition}: {where}")

    consumer.subscribe([sc.TOPIC_VACANCIES], on_assign=on_assign)
    sc.log(NAME, f"старт: группа={sc.GROUP_DECISION}, модель={rules.MODEL_NAME}, пауза={sc.PAUSE_SEC} c на вакансию")
    processed = 0
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            sc.log(NAME, f"ошибка consumer: {msg.error()}")
            continue
        try:
            v = json.loads(msg.value().decode("utf-8"))
            vid = int(v["vacancy_id"])
        except Exception as e:
            sc.log(NAME, f"битое сообщение offset={msg.offset()} пропущено: {e}")
            consumer.commit(message=msg, asynchronous=False)
            continue
        time.sleep(sc.PAUSE_SEC)
        answer = {
            "vacancy_id": vid,
            "grade": rules.decide_grade(v.get("name"), v.get("description")),
            "work_format": rules.decide_format(v.get("name"), v.get("description")),
            "model": rules.MODEL_NAME,
            "answered_at": sc.now_iso(),
        }
        producer.produce(sc.TOPIC_ANSWERS, key=str(vid), value=json.dumps(answer, ensure_ascii=False).encode("utf-8"))
        producer.flush()
        consumer.commit(message=msg, asynchronous=False)
        processed += 1
        sc.log(NAME, f"#{processed} offset={msg.offset()} vacancy_id={vid} grade={answer['grade']} work_format={answer['work_format']}")


if __name__ == "__main__":
    main()
