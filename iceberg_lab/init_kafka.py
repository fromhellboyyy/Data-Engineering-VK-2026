from confluent_kafka.admin import AdminClient, NewTopic

import stream_config as sc

admin = AdminClient({"bootstrap.servers": sc.BOOTSTRAP})
futures = admin.create_topics(
    [NewTopic(t, num_partitions=1, replication_factor=1) for t in (sc.TOPIC_VACANCIES, sc.TOPIC_ANSWERS)]
)
for topic, f in futures.items():
    try:
        f.result()
        print("топик создан:", topic)
    except Exception as e:
        print("топик", topic, "->", e)
md = admin.list_topics(timeout=10)
for name in sorted(md.topics):
    if not name.startswith("__"):
        t = md.topics[name]
        print("топик:", name, "| партиций:", len(t.partitions))
