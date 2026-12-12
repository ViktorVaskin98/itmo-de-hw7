import argparse
import json

import pandas as pd

from hhstream.lake import catalog, snapshot_line
from hhstream.settings import SILVER, Settings

FIELDS = ("vacancy_id", "published_at", "name", "description", "schedule", "experience")


def select(silver: pd.DataFrame, size: int) -> tuple[pd.DataFrame, dict[str, int]]:
    ordered = silver.sort_values(["published_at", "vacancy_id"], ascending=[False, False], kind="stable")
    deduped = ordered.drop_duplicates("description", keep="first")
    stats = {
        "silver": len(silver),
        "empty_description": int(silver["description"].fillna("").str.strip().eq("").sum()),
        "after_dedup": len(deduped),
        "dropped_as_duplicates": len(ordered) - len(deduped),
    }
    return deduped.head(size).reset_index(drop=True), stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Этап 1: батч вакансий из silver ДЗ 6")
    parser.add_argument("--size", type=int, default=Settings().batch_size)
    args = parser.parse_args()
    s = Settings()

    table = catalog(s).load_table(SILVER)
    print(f"[batch] source {snapshot_line(table)}")
    silver = table.scan(selected_fields=FIELDS).to_pandas()
    batch, stats = select(silver, args.size)
    print(
        f"[batch] silver rows={stats['silver']}, empty description={stats['empty_description']}, "
        f"unique descriptions={stats['after_dedup']} (dropped {stats['dropped_as_duplicates']} repeats)"
    )

    order_ok = all(
        (a.published_at, a.vacancy_id) > (b.published_at, b.vacancy_id)
        for a, b in zip(batch.itertuples(), batch.iloc[1:].itertuples(), strict=False)
    )
    lengths = batch["description"].str.len()
    print(
        f"[batch] taken {len(batch)}: published {batch.published_at.min()} .. {batch.published_at.max()}, "
        f"ids unique={batch.vacancy_id.is_unique}, strictly ordered (date desc, id desc)={order_ok}"
    )
    print(
        f"[batch] description length, chars: min={lengths.min()}, median={int(lengths.median())}, "
        f"max={lengths.max()}, longer than 1500: {int((lengths > 1500).sum())}"
    )
    print("[batch] by publication date:")
    print(batch.groupby("published_at").size().sort_index(ascending=False).to_string())
    print("[batch] first and last rows:")
    view = batch[["vacancy_id", "published_at", "name"]]
    print(pd.concat([view.head(5), view.tail(3)]).to_string())

    s.data.mkdir(parents=True, exist_ok=True)
    with s.batch_file.open("w", encoding="utf-8", newline="\n") as f:
        for row in batch.itertuples(index=False):
            f.write(
                json.dumps(
                    {
                        "vacancy_id": int(row.vacancy_id),
                        "published_at": row.published_at.isoformat(),
                        "name": row.name,
                        "description": row.description,
                        "schedule": row.schedule,
                        "experience": row.experience,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    print(f"[batch] written {s.batch_file.relative_to(s.data.parent).as_posix()} ({len(batch)} lines)")


if __name__ == "__main__":
    main()
