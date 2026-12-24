"""Spike for docs/design/iceberg.md: commit a run's Parquet into an Iceberg table, read it with DuckDB.

Not part of pipeyard, and pyiceberg is not a dependency of it. With the AWS Emulator up
(`task emulator`), run from the repository root:

    uv run --with "pyiceberg[glue,pyarrow]" python docs/design/iceberg_spike.py

The "container" below does what a pipeline container does today: writes Parquet under
run=<id>/. Nothing is rewritten. The "control plane" then registers those files in the
dataset's table as one commit, which is what settling a run would do.
"""

import os
import threading
import warnings

from pipeyard.config import Settings

s = Settings()
CA = os.path.abspath(s.s3_ca_bundle)  # the emulator's certificate; set before pyarrow loads
os.environ["AWS_CA_BUNDLE"] = os.environ["SSL_CERT_FILE"] = CA
warnings.simplefilter("ignore")

import boto3  # noqa: E402
import duckdb  # noqa: E402
import pyarrow.fs as pafs  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyiceberg  # noqa: E402
from pyiceberg.catalog import load_catalog  # noqa: E402

ORG, DATASET = "spike", "orders"
ROOT = f"s3://{s.bucket}/orgs/{ORG}/datasets/{DATASET}"
NAME = f"pipeyard_{ORG}.{DATASET}"  # one Glue database per org
KEYS = {"aws_access_key_id": s.s3_access_key, "aws_secret_access_key": s.s3_secret_key}
s3 = boto3.client("s3", endpoint_url=s.s3_endpoint_url, region_name=s.region, verify=CA, **KEYS)
fs = pafs.S3FileSystem(
    endpoint_override=s.s3_endpoint_url, access_key=s.s3_access_key,
    secret_key=s.s3_secret_key, region=s.region,
)  # fmt: skip

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;")
con.execute(f"SET ca_cert_file = '{CA}'")
con.execute(
    f"CREATE SECRET (TYPE s3, KEY_ID '{s.s3_access_key}', SECRET '{s.s3_secret_key}', "
    f"REGION '{s.region}', ENDPOINT '{s.s3_endpoint_url.split('://')[1]}', "
    "URL_STYLE 'path', USE_SSL true)"
)


def catalogue():
    return load_catalog(
        "spike",
        **{
            "type": "glue", "glue.endpoint": s.s3_endpoint_url, "glue.region": s.region,
            "glue.access-key-id": s.s3_access_key, "glue.secret-access-key": s.s3_secret_key,
            "s3.endpoint": s.s3_endpoint_url, "s3.region": s.region,
            "s3.access-key-id": s.s3_access_key, "s3.secret-access-key": s.s3_secret_key,
        },
    )  # fmt: skip


def container(run_id: str, select: str) -> str:
    """A pipeline container, as it is today: Parquet straight into its run folder."""
    uri = f"{ROOT}/run={run_id}/part-0.parquet"
    con.execute(f"COPY ({select}) TO '{uri}' (FORMAT parquet)")
    return uri


def schema_of(uri: str):
    return pq.read_schema(uri.removeprefix("s3://"), filesystem=fs)


def publish(table) -> None:
    """A stable address for readers that have S3 and nothing else: a version hint."""
    location = table.metadata_location
    key = location.split("/", 3)[3].rsplit("/", 1)[0] + "/version-hint.text"
    stem = location.rsplit("/", 1)[1].removesuffix(".metadata.json")
    s3.put_object(Bucket=s.bucket, Key=key, Body=stem.encode())


def count(sql_from: str) -> int:
    return con.execute(f"SELECT count(*) FROM {sql_from}").fetchone()[0]


print(f"pyiceberg {pyiceberg.__version__}, duckdb {duckdb.__version__}, catalogue: Glue (emulator)")
cat = catalogue()
try:
    cat.create_namespace(f"pipeyard_{ORG}")
except Exception:  # noqa: BLE001, S110 - it is there from an earlier go
    pass
try:
    cat.drop_table(NAME)
except Exception:  # noqa: BLE001, S110
    pass

ORDERS = "SELECT i AS order_id, (i * 1.5)::DOUBLE AS amount, 'eu' AS region FROM range({}, {}) t(i)"

print("\n1. Two runs succeed, a third fails")
first = container("20261224t100000z-aaaaaaaa", ORDERS.format(0, 100))
table = cat.create_table(NAME, schema=schema_of(first), location=f"{ROOT}/_table")
table.add_files([first])  # run 1 settles: one commit
second = container("20261224t110000z-bbbbbbbb", ORDERS.format(100, 150))
table.add_files([second])  # run 2 settles
container("20261224t120000z-cccccccc", ORDERS.format(1000, 1999))  # run 3 fails: never registered
publish(table)
print("   the table, read by DuckDB:        ", count(f"iceberg_scan('{ROOT}/_table')"), "rows")
print(
    "   every Parquet file under run=*/:  ",
    count(f"read_parquet('{ROOT}/run=*/*.parquet')"),
    "rows",
)
print("   objects written under _table/:    ",
      s3.list_objects_v2(Bucket=s.bucket, Prefix=f"orgs/{ORG}/datasets/{DATASET}/_table/")["KeyCount"])  # fmt: skip

print("\n2. Time travel")
oldest = table.snapshots()[0].snapshot_id
print("   as of run 1:", count(f"iceberg_scan('{table.metadata_location}', snapshot_from_id = {oldest})"), "rows")  # fmt: skip

print("\n3. A run adds a column")
third = container("20261224t130000z-dddddddd", ORDERS.format(150, 170).replace(" FROM", ", ('web-' || (i % 2)::VARCHAR) AS channel FROM"))  # fmt: skip
try:
    table.add_files([third])
except Exception as e:  # noqa: BLE001
    print("   registering it as it is: refused:", str(e).splitlines()[0])
with table.update_schema() as update:
    update.union_by_name(schema_of(third))
table.add_files([third])
publish(table)
found = con.execute(
    f"SELECT count(*), count(channel) FROM iceberg_scan('{ROOT}/_table')"
).fetchone()
print(
    f"   after adding the column to the table: {found[0]} rows, {found[1]} of them with a channel"
)

print("\n4. A run changes a column's type")
fourth = container("20261224t140000z-eeeeeeee", ORDERS.format(0, 5).replace("i AS order_id", "i::VARCHAR AS order_id"))  # fmt: skip
try:
    with table.update_schema() as update:
        update.union_by_name(schema_of(fourth))
    print("   accepted")
except Exception as e:  # noqa: BLE001
    print("   refused:", str(e).splitlines()[0])

print("\n5. Delete one run")
table = catalogue().load_table(NAME)
files = [
    t.file
    for t in table.scan().plan_files()
    if "/run=20261224t110000z-bbbbbbbb/" in t.file.file_path
]
with table.transaction() as tx, tx.update_snapshot().overwrite() as overwrite:
    for file in files:
        overwrite.delete_data_file(file)
publish(table)
print("   the table now:", count(f"iceberg_scan('{ROOT}/_table')"), "rows;",
      "the run's Parquet is still in S3:", fs.get_file_info(second.removeprefix("s3://")).size > 0)  # fmt: skip

print("\n6. Two runs settle at the same moment")
one, two = catalogue().load_table(NAME), catalogue().load_table(NAME)
uris = [
    container("20261224t150000z-ffffffff", ORDERS.format(300, 307).replace(" FROM", ", ('web-' || (i % 2)::VARCHAR) AS channel FROM")),
    container("20261224t150000z-99999999", ORDERS.format(400, 403).replace(" FROM", ", ('web-' || (i % 2)::VARCHAR) AS channel FROM")),
]  # fmt: skip
outcome = {}


def settle(name, handle, uri):
    try:
        handle.add_files([uri])
        outcome[name] = "committed"
    except Exception as e:  # noqa: BLE001
        outcome[name] = f"{type(e).__name__}: {e}"


threads = [
    threading.Thread(target=settle, args=a) for a in (("a", one, uris[0]), ("b", two, uris[1]))
]
[t.start() for t in threads]
[t.join() for t in threads]
table = catalogue().load_table(NAME)
print("  ", outcome, "->", count(f"iceberg_scan('{table.metadata_location}')"), "rows")

cat.drop_table(NAME)  # leave the emulator as it was found
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=s.bucket, Prefix=f"orgs/{ORG}/"):
    for obj in page.get("Contents", []):
        s3.delete_object(Bucket=s.bucket, Key=obj["Key"])
