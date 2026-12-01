# CMS Hospitals Data Engineering Assessment — Question 13

## What this solution does

1. Reads the CMS Provider Data metastore endpoint.
2. Selects datasets whose `theme` contains `Hospitals` and that expose a CSV distribution.
3. Downloads the CSV files concurrently using a configurable thread pool.
4. Converts headers to snake_case (including punctuation, spaces, curly apostrophes, and mixed case).
5. Stores each successfully processed dataset's CMS `modified` timestamp and download URL in SQLite.
6. On subsequent daily runs, skips datasets whose `modified` timestamp and URL have not changed.
7. Writes through temporary files and atomically replaces the final CSV, and records metadata only after successful processing.

## Requirements

- Python 3.9+
- Install dependencies:

```bash
python -m pip install -r requirements.txt
```

## Run

```bash
python cms_hospitals_etl.py
```

Optional configuration:

```bash
python cms_hospitals_etl.py --output-dir ./data --metadata-db ./state/cms_metadata.sqlite3 --workers 8
```

The script is platform-independent and uses only standard-library modules plus `requests`.

## Schedule it daily

The script is designed to be invoked once per day by the operating system scheduler:

- Linux: add a cron entry, for example `0 2 * * * cd /path/to/job && /usr/bin/python3 cms_hospitals_etl.py >> job.log 2>&1`
- Windows: create a Task Scheduler task that runs `python.exe` with the argument `C:\path\to\cms_hospitals_etl.py` daily.

Keep the SQLite metadata database and output directory on persistent storage. Do not run two copies concurrently against the same metadata database; use a scheduler setting or OS-level lock to prevent overlapping runs.

## Sample output

`sample_output.csv` illustrates the header normalization. It is a small synthetic example, not a claim that these exact rows were downloaded from CMS.

Input header:
`Provider ID, Patients’ rating of the facility linear mean score, Overall Rating!`

Output header:
`provider_id,patients_rating_of_the_facility_linear_mean_score,overall_rating`

Example console summary:

```text
INFO Reading CMS dataset metastore
INFO Found N Hospitals CSV datasets in CMS metastore
INFO N changed/new datasets to download; 0 unchanged datasets skipped
INFO Processed Example Hospital Dataset -> cms_hospitals_data/example-id_Example_Hospital_Dataset.csv
INFO Run complete. downloaded=N skipped=0 failed=0
```

On the next run, if CMS has not changed those datasets:

```text
INFO 0 changed/new datasets to download; N unchanged datasets skipped
INFO Run complete. downloaded=0 skipped=N failed=0
```

`N` depends on the live CMS catalog at the time the job runs.

## Notes / design decisions

- The metastore's `modified` value is used as the change indicator. The dataset is downloaded again if that value or its download URL changes.
- Metadata is committed per dataset only after the CSV has been fully written. A failed download therefore remains eligible for retry.
- Dataset identifiers are used in filenames to avoid collisions between similarly named datasets.
- The CMS catalog can change over time; the script discovers datasets dynamically rather than hard-coding dataset IDs.
- For production use, monitor the process exit code/logs and back up the SQLite state file.
