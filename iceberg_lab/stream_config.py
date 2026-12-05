import os
from datetime import datetime, timezone

import config

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"
ANSWERS_TABLE = "stream.vacancy_answers"
BATCH_FILE = config.OUT_DIR / "batch_vacancies.jsonl"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "150"))
PAUSE_SEC = float(os.getenv("PAUSE_SEC", "1.5"))
LOG_DIR = config.BASE / "logs"


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def log(name, msg):
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    line = f"{now_iso()} [{name}] {msg}"
    print(line, flush=True)
    with open(LOG_DIR / f"{name}.log", "a", encoding="utf-8") as f:
        f.write(line + "\n")
