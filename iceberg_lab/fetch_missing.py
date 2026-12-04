import boto3

import config

c = boto3.client(
    "s3",
    endpoint_url=config.S3_ENDPOINT,
    aws_access_key_id=config.S3_KEY,
    aws_secret_access_key=config.S3_SECRET,
    region_name="us-east-1",
)
print("бакеты:", [b["Name"] for b in c.list_buckets()["Buckets"]])
config.JSON_DIR.mkdir(parents=True, exist_ok=True)
have = {p.name for p in config.JSON_DIR.glob("*.json")}
keys = []
for page in c.get_paginator("list_objects_v2").paginate(Bucket="vacancies-dataset"):
    keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".json") and "/" not in o["Key"]]
print("в бакете vacancies-dataset json:", len(keys), "| локально:", len(have))
new = 0
for k in keys:
    if k in have:
        continue
    body = c.get_object(Bucket="vacancies-dataset", Key=k)["Body"].read()
    (config.JSON_DIR / k).write_bytes(body)
    new += 1
    print("докачан:", k)
print("докачано новых:", new, "| теперь локально:", len(list(config.JSON_DIR.glob("*.json"))))