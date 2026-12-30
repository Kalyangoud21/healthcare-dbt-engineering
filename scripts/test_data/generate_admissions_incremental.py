import csv
import gzip
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

columns = [
    "subject_id",
    "hadm_id",
    "admittime",
    "dischtime",
    "deathtime",
    "admission_type",
    "admit_provider_id",
    "admission_location",
    "discharge_location",
    "insurance",
    "language",
    "marital_status",
    "race",
    "edregtime",
    "edouttime",
    "hospital_expire_flag",
]

test_files = {
    "admissions_incremental_001.csv.gz": [
        [
            90000001,
            99000001,
            "2150-06-10 08:00:00",
            "2150-06-13 10:00:00",
            "",
            "EW EMER.",
            "P90001",
            "EMERGENCY ROOM",
            "HOME",
            "Private",
            "ENGLISH",
            "MARRIED",
            "UNKNOWN",
            "2150-06-10 07:30:00",
            "2150-06-10 08:00:00",
            0,
        ]
    ],
    "admissions_incremental_002.csv.gz": [
        [
            90000002,
            99000002,
            "2160-08-15 09:00:00",
            "2160-08-18 14:00:00",
            "",
            "EW EMER.",
            "P90002",
            "EMERGENCY ROOM",
            "HOME",
            "Private",
            "ENGLISH",
            "SINGLE",
            "UNKNOWN",
            "2160-08-15 08:30:00",
            "2160-08-15 09:00:00",
            0,
        ]
    ],
}

for file_name, records in test_files.items():

    output_path = PROJECT_ROOT / file_name

    with gzip.open(
        output_path,
        "xt",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.writer(file)
        writer.writerow(columns)
        writer.writerows(records)

    print(f"File created: {output_path}")
    print(f"Total records: {len(records)}")
    print(f"Total columns: {len(columns)}")
    print("-" * 60)