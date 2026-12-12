from datetime import UTC, datetime

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType

from hhstream.settings import ANSWERS, CATALOG, Settings

ANSWER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
    NestedField(6, "grade_confidence", DoubleType(), required=True),
    NestedField(7, "work_format_confidence", DoubleType(), required=True),
    NestedField(8, "chunks", IntegerType(), required=True),
    identifier_field_ids=[1],
)
ANSWER_COLUMNS = [f.name for f in ANSWER_SCHEMA.fields]


def catalog(settings: Settings | None = None) -> Catalog:
    s = settings or Settings()
    if not s.catalog_db.exists():
        raise FileNotFoundError(f"catalog of hw6 not found: {s.catalog_db}")
    return SqlCatalog(
        CATALOG,
        uri=f"sqlite:///{s.catalog_db.as_posix()}",
        warehouse="file:" + s.warehouse.as_posix(),
    )


def answers_table(cat: Catalog, recreate: bool = False) -> Table:
    namespace = ANSWERS.split(".")[0]
    if (namespace,) not in cat.list_namespaces():
        cat.create_namespace(namespace)
    if recreate and cat.table_exists(ANSWERS):
        cat.purge_table(ANSWERS)
    if cat.table_exists(ANSWERS):
        return cat.load_table(ANSWERS)
    return cat.create_table(
        ANSWERS,
        schema=ANSWER_SCHEMA,
        properties={"write.format.default": "parquet", "write.parquet.compression-codec": "zstd"},
    )


def arrow_rows(rows: list[dict[str, object]]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=ANSWER_SCHEMA.as_arrow())


def when(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def snapshot_line(table: Table) -> str:
    snap = table.current_snapshot()
    name = ".".join(table.name())
    if snap is None:
        return f"{name}: no snapshots"
    props = snap.summary.additional_properties if snap.summary else {}
    op = snap.summary.operation.value if snap.summary else "?"
    return (
        f"{name}: snapshot {snap.snapshot_id} ({op}, {when(snap.timestamp_ms)}), "
        f"records={props.get('total-records')}, data files={props.get('total-data-files')}"
    )
