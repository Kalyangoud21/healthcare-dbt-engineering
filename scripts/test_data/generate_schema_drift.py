import csv
import gzip
from pathlib import Path

output_file = Path(
    "patients_incremental_002_schema_drift.csv.gz"
)

columns = [
    "subject_id",
    "gender",
    "anchor_age",
    "anchor_year",
    "anchor_year_group",
    "dod",
    "blood_group",
    "marital_status"
]

records = [
    {
        "subject_id": 90000001,
        "gender": "M",
        "anchor_age": 45,
        "anchor_year": 2150,
        "anchor_year_group": "2014 - 2016",
        "dod": "",
        "blood_group": "O+",
        "marital_status": "MARRIED"
    },
    {
        "subject_id": 90000002,
        "gender": "F",
        "anchor_age": 38,
        "anchor_year": 2160,
        "anchor_year_group": "2017 - 2019",
        "dod": "",
        "blood_group": "A+",
        "marital_status": "SINGLE"
    }
]

with gzip.open(
    output_file,
    "wt",
    encoding="utf-8",
    newline=""
) as file:

    writer = csv.DictWriter(
        file,
        fieldnames=columns
    )

    writer.writeheader()
    writer.writerows(records)

print(f"File created: {output_file.resolve()}")
print(f"Total records: {len(records)}")
print(f"Total columns: {len(columns)}")