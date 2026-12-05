import sys

import boto3

import config


def client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_KEY,
        aws_secret_access_key=config.S3_SECRET,
        region_name="us-east-1",
    )


def main():
    c = client()
    if len(sys.argv) > 1 and sys.argv[1] == "list":
        total = 0
        for page in c.get_paginator("list_objects_v2").paginate(Bucket=config.BUCKET):
            for o in page.get("Contents", []):
                total += 1
                print(f"{o['Size']:>10}  {o['LastModified']:%Y-%m-%d %H:%M:%S}  {o['Key']}")
        print("Всего объектов:", total)
        return
    if len(sys.argv) > 1 and sys.argv[1] == "wipe":
        n = 0
        for page in c.get_paginator("list_objects_v2").paginate(Bucket=config.BUCKET):
            objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if objs:
                c.delete_objects(Bucket=config.BUCKET, Delete={"Objects": objs})
                n += len(objs)
        print("Удалено объектов:", n)
        return
    names = [b["Name"] for b in c.list_buckets()["Buckets"]]
    if config.BUCKET in names:
        print("Бакет уже есть:", config.BUCKET)
    else:
        c.create_bucket(Bucket=config.BUCKET)
        print("Бакет создан:", config.BUCKET)
    print("Бакеты:", [b["Name"] for b in c.list_buckets()["Buckets"]])


if __name__ == "__main__":
    main()