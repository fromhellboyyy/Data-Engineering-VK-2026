import os

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC

import config


def get_catalog():
    config.CATALOG_DB.parent.mkdir(parents=True, exist_ok=True)
    config.OUT_DIR.mkdir(parents=True, exist_ok=True)
    props = {"uri": f"sqlite:///{config.CATALOG_DB.as_posix()}"}
    if config.STORAGE == "s3":
        props.update(
            {
                "warehouse": f"s3://{config.BUCKET}/warehouse",
                "s3.endpoint": config.S3_ENDPOINT,
                "s3.access-key-id": config.S3_KEY,
                "s3.secret-access-key": config.S3_SECRET,
                "s3.region": "us-east-1",
                "s3.force-virtual-addressing": "false",
            }
        )
    else:
        props["warehouse"] = (config.BASE / "warehouse").as_uri()
    return SqlCatalog("lakehouse", **props)


def get_spark(name):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName(name)
        .config("spark.driver.memory", os.getenv("SPARK_MEM", "4g"))
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def recreate_table(catalog, identifier, schema, spec=None):
    catalog.create_namespace_if_not_exists(identifier.split(".")[0])
    if catalog.table_exists(identifier):
        catalog.drop_table(identifier)
    return catalog.create_table(
        identifier,
        schema=schema,
        partition_spec=spec if spec is not None else UNPARTITIONED_PARTITION_SPEC,
        properties={"write.format.default": "parquet"},
    )


def arrow_to_spark(spark, arrow_table, spark_schema):
    cols = [f.name for f in spark_schema.fields]
    rows = [tuple(r[c] for c in cols) for r in arrow_table.to_pylist()]
    return spark.createDataFrame(rows, spark_schema)


def spark_to_arrow(df, iceberg_table):
    schema = schema_to_pyarrow(iceberg_table.schema())
    names = [f.name for f in schema]
    rows = [r.asDict(recursive=True) for r in df.select(*names).collect()]
    return pa.Table.from_pylist(rows, schema=schema)
