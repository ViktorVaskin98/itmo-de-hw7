import sqlite3

from hhstream.lake import catalog, snapshot_line
from hhstream.settings import ANSWERS, Settings


def main() -> None:
    s = Settings()
    print(f"[catalog] {s.catalog_db.as_posix()} (catalog of hw6)")
    with sqlite3.connect(s.catalog_db) as db:
        rows = db.execute(
            "select table_namespace, table_name, metadata_location from iceberg_tables order by 1, 2"
        ).fetchall()
    for ns, name, location in rows:
        print(f"  {ns + '.' + name:26} {location.replace('file:' + s.warehouse.as_posix(), 'warehouse')}")
    cat = catalog(s)
    table = cat.load_table(ANSWERS)
    print(f"[catalog] {snapshot_line(table)}")
    print(f"[catalog] schema:\n{table.schema()}")
    schema = table.schema()
    print(f"[catalog] identifier fields: {[schema.find_column_name(i) for i in schema.identifier_field_ids]}")
    folder = s.warehouse / "stream" / "vacancy_answers"
    data = sorted((folder / "data").glob("*.parquet"))
    meta = sorted((folder / "metadata").iterdir())
    size = sum(p.stat().st_size for p in data) / 1024
    print(f"[catalog] warehouse/stream/vacancy_answers: {len(data)} parquet files ({size:.0f} KiB)")
    print(f"[catalog] metadata files: {len(meta)}")


if __name__ == "__main__":
    main()
