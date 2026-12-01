#!/usr/bin/env python3
"""
Download CMS Provider Data CSV datasets whose theme includes "Hospitals".

- Reads the CMS Provider Data metastore.
- Downloads changed datasets concurrently.
- Normalizes CSV headers to snake_case.
- Uses SQLite to remember each successfully processed dataset's modified timestamp
  and download URL, so unchanged datasets are skipped on later runs.
- Uses temporary files + atomic replacement to avoid leaving partial output files.

Run:
    python cms_hospitals_etl.py
    python cms_hospitals_etl.py --output-dir ./data --workers 8
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import sqlite3
import tempfile
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import requests

METASTORE_URL = (
    "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items"
)
REQUEST_TIMEOUT = (15, 180)
USER_AGENT = "CMS-Hospitals-Data-Downloader/1.0"


def snake_case(header: str) -> str:
    """Convert mixed-case labels and punctuation to stable snake_case names."""
    value = unicodedata.normalize("NFKD", header)
    value = value.encode("ascii", "ignore").decode("ascii")
    value = value.replace("&", " and ")
    value = re.sub(r"[’'`]", "", value)
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value)
    value = re.sub(r"[^A-Za-z0-9]+", "_", value)
    value = re.sub(r"_+", "_", value).strip("_").lower()
    return value or "unnamed_column"


def get_datasets(session: requests.Session) -> list[dict[str, Any]]:
    response = session.get(
        METASTORE_URL,
        headers={"Accept": "application/json"},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    payload = response.json()

    # CMS currently returns a JSON array. These fallbacks make the reader
    # tolerant of common catalog response envelopes.
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("items", "results", "@graph", "data"):
            if isinstance(payload.get(key), list):
                return payload[key]
    raise ValueError("Unexpected CMS metastore response structure")


def hospital_csv_datasets(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    selected = []
    for item in items:
        themes = item.get("theme") or []
        if isinstance(themes, str):
            themes = [themes]
        if not any(str(theme).strip().casefold() == "hospitals" for theme in themes):
            continue

        distributions = item.get("distribution") or []
        csv_distribution = next(
            (
                dist for dist in distributions
                if isinstance(dist, dict)
                and dist.get("downloadURL")
                and (
                    "csv" in str(dist.get("mediaType", "")).casefold()
                    or str(dist["downloadURL"]).lower().split("?")[0].endswith(".csv")
                )
            ),
            None,
        )
        if not csv_distribution:
            logging.warning(
                "Skipping %s: no CSV download URL found",
                item.get("identifier", item.get("title", "unknown dataset")),
            )
            continue

        selected.append({
            "identifier": str(item.get("identifier") or item.get("title") or "unknown"),
            "title": str(item.get("title") or "untitled_dataset"),
            "modified": str(item.get("modified") or ""),
            "url": str(csv_distribution["downloadURL"]),
        })
    return selected


def init_metadata(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dataset_runs (
            identifier TEXT PRIMARY KEY,
            modified TEXT NOT NULL,
            download_url TEXT NOT NULL,
            output_file TEXT NOT NULL,
            downloaded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    return conn


def needs_download(conn: sqlite3.Connection, dataset: dict[str, str]) -> bool:
    row = conn.execute(
        "SELECT modified, download_url FROM dataset_runs WHERE identifier = ?",
        (dataset["identifier"],),
    ).fetchone()
    return row is None or row != (dataset["modified"], dataset["url"])


def safe_filename(dataset: dict[str, str]) -> str:
    label = f'{dataset["identifier"]}_{dataset["title"]}'
    label = re.sub(r"[^A-Za-z0-9._-]+", "_", label).strip("._")
    return (label[:150] or "cms_dataset") + ".csv"


def download_and_normalize(
    dataset: dict[str, str], output_dir: Path
) -> tuple[dict[str, str], str]:
    """Download one CSV and normalize its header before atomically publishing it."""
    output_dir.mkdir(parents=True, exist_ok=True)
    filename = safe_filename(dataset)
    final_path = output_dir / filename

    with requests.get(
        dataset["url"],
        headers={"User-Agent": USER_AGENT},
        stream=True,
        timeout=REQUEST_TIMEOUT,
    ) as response:
        response.raise_for_status()
        # Stream the response to a temporary raw file; this avoids holding a
        # potentially large CMS dataset entirely in memory.
        with tempfile.NamedTemporaryFile(
            mode="wb", delete=False, dir=output_dir, suffix=".download"
        ) as raw:
            raw_path = Path(raw.name)
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    raw.write(chunk)

    normalized_tmp = None
    try:
        # utf-8-sig handles CSVs with or without a UTF-8 BOM.
        with raw_path.open("r", encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source)
            try:
                original_header = next(reader)
            except StopIteration:
                raise ValueError(f"Downloaded CSV is empty: {dataset['url']}")

            normalized_header = []
            seen = {}
            for column in original_header:
                name = snake_case(column)
                # Keep names unique if two source labels normalize identically.
                seen[name] = seen.get(name, 0) + 1
                if seen[name] > 1:
                    name = f"{name}_{seen[name]}"
                normalized_header.append(name)

            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="",
                delete=False,
                dir=output_dir,
                suffix=".tmp",
            ) as target:
                normalized_tmp = Path(target.name)
                writer = csv.writer(target)
                writer.writerow(normalized_header)
                writer.writerows(reader)

        normalized_tmp.replace(final_path)
    finally:
        raw_path.unlink(missing_ok=True)
        if normalized_tmp and normalized_tmp.exists():
            normalized_tmp.unlink(missing_ok=True)

    return dataset, str(final_path)


def run(output_dir: Path, db_path: Path, workers: int) -> None:
    logging.info("Reading CMS dataset metastore")
    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT})
        all_items = get_datasets(session)

    datasets = hospital_csv_datasets(all_items)
    logging.info("Found %d Hospitals CSV datasets in CMS metastore", len(datasets))

    conn = init_metadata(db_path)
    try:
        pending = [d for d in datasets if needs_download(conn, d)]
        logging.info(
            "%d changed/new datasets to download; %d unchanged datasets skipped",
            len(pending), len(datasets) - len(pending)
        )

        successes = 0
        failures = 0
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {
                executor.submit(download_and_normalize, dataset, output_dir): dataset
                for dataset in pending
            }
            for future in as_completed(futures):
                dataset = futures[future]
                try:
                    completed, output_file = future.result()
                    # Persist metadata only after the file is fully downloaded
                    # and atomically moved into place.
                    conn.execute(
                        """
                        INSERT INTO dataset_runs
                            (identifier, modified, download_url, output_file, downloaded_at)
                        VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT(identifier) DO UPDATE SET
                            modified = excluded.modified,
                            download_url = excluded.download_url,
                            output_file = excluded.output_file,
                            downloaded_at = CURRENT_TIMESTAMP
                        """,
                        (
                            completed["identifier"],
                            completed["modified"],
                            completed["url"],
                            output_file,
                        ),
                    )
                    conn.commit()
                    successes += 1
                    logging.info("Processed %s -> %s", completed["title"], output_file)
                except Exception:
                    failures += 1
                    logging.exception(
                        "Failed dataset %s (%s)",
                        dataset["identifier"], dataset["title"]
                    )

        logging.info(
            "Run complete. downloaded=%d skipped=%d failed=%d",
            successes, len(datasets) - len(pending), failures
        )
        if failures:
            raise RuntimeError(f"{failures} dataset(s) failed; they will be retried next run")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("cms_hospitals_data"))
    parser.add_argument(
        "--metadata-db", type=Path, default=Path("cms_hospitals_metadata.sqlite3")
    )
    parser.add_argument("--workers", type=int, default=5)
    args = parser.parse_args()

    if args.workers < 1:
        parser.error("--workers must be at least 1")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    run(args.output_dir, args.metadata_db, args.workers)


if __name__ == "__main__":
    main()
