
"""Reusable source dataset integrity validation framework."""

import argparse
import hashlib
import re
import stat
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath

@dataclass(frozen=True)
class ManifestEntry:
    """Represent a single checksum manifest entry."""

    relative_path: str
    expected_sha256: str
    line_number: int

@dataclass(frozen=True)
class ResolvedManifestEntry:
    """Represent a manifest entry with a validated source path."""

    relative_path: str
    absolute_path: Path
    expected_sha256: str
    line_number: int

@dataclass(frozen=True)
class FileValidationResult:
    """Represent the integrity validation result of a source file."""

    relative_path: str
    expected_sha256: str
    actual_sha256: str | None
    file_size_bytes: int | None
    status: str
    message: str
    
def positive_integer(value: str) -> int:
    """Validate that an argument is a positive integer."""
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "Expected an integer."
        ) from exc

    if number <= 0:
        raise argparse.ArgumentTypeError(
            "Value must be greater than zero."
        )

    return number


def parse_arguments() -> argparse.Namespace:
    """Parse runtime parameters for source integrity validation."""

    parser = argparse.ArgumentParser(
        description="Validate source dataset integrity using SHA-256."
    )

    parser.add_argument(
        "--dataset-root",
        type=Path,
        required=True,
        help="Root directory containing the source dataset."
    )

    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("SHA256SUMS.txt"),
        help="Checksum manifest path relative to the dataset root."
    )

    parser.add_argument(
        "--expected-count",
        type=positive_integer,
        default=None,
        help="Expected number of entries in the checksum manifest."
    )

    parser.add_argument(
        "--report-path",
        type=Path,
        default=None,
        help="Optional destination for the JSON validation report."
    )

    return parser.parse_args()

def validate_dataset_root(dataset_root: Path) -> Path:
    """Validate and resolve the source dataset directory."""

    resolved_root = dataset_root.expanduser().resolve()

    if not resolved_root.exists():
        raise FileNotFoundError(
            f"Dataset root does not exist: {resolved_root}"
        )

    if not resolved_root.is_dir():
        raise NotADirectoryError(
            f"Dataset root is not a directory: {resolved_root}"
        )

    return resolved_root


def validate_manifest(
    dataset_root: Path,
    manifest: Path
) -> Path:
    """Validate and resolve the checksum manifest."""

    if manifest.is_absolute() or manifest.anchor:
        raise ValueError(
            "Manifest path must be relative to the dataset root."
        )

    manifest_path = (dataset_root / manifest).resolve()

    if not manifest_path.is_relative_to(dataset_root):
        raise ValueError(
            "Manifest path must remain inside the dataset root."
        )

    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Checksum manifest does not exist: {manifest_path}"
        )

    if not manifest_path.is_file():
        raise ValueError(
            f"Manifest path is not a file: {manifest_path}"
        )

    if manifest_path.stat().st_size == 0:
        raise ValueError(
            f"Checksum manifest is empty: {manifest_path}"
        )

    return manifest_path


def parse_manifest(
    manifest_path: Path
) -> list[ManifestEntry]:
    """Parse and validate SHA-256 checksum manifest entries."""

    entries: list[ManifestEntry] = []
    seen_paths: set[str] = set()

    pattern = re.compile(
        r"^([a-fA-F0-9]{64})[ \t]+\*?(.+)$"
    )

    with manifest_path.open(
        mode="r",
        encoding="utf-8-sig"
    ) as manifest_file:

        for line_number, raw_line in enumerate(
            manifest_file,
            start=1
        ):
            line = raw_line.rstrip("\r\n")

            if not line.strip():
                continue

            match = pattern.fullmatch(line)

            if not match:
                raise ValueError(
                    f"Invalid manifest entry at "
                    f"line {line_number}."
                )

            expected_hash = match.group(1).lower()
            relative_path = match.group(2)

            if not relative_path.strip():
                raise ValueError(
                    f"Missing filename at "
                    f"line {line_number}."
                )

            if relative_path in seen_paths:
                raise ValueError(
                    f"Duplicate manifest entry at "
                    f"line {line_number}: "
                    f"{relative_path}"
                )

            seen_paths.add(relative_path)

            entries.append(
                ManifestEntry(
                    relative_path=relative_path,
                    expected_sha256=expected_hash,
                    line_number=line_number
                )
            )

    if not entries:
        raise ValueError(
            "Manifest contains no valid entries."
        )

    return entries

def validate_entry_count(
    entries: list[ManifestEntry],
    expected_count: int | None
) -> None:
    """Validate the expected number of manifest entries."""

    if expected_count is None:
        return

    actual_count = len(entries)

    if actual_count != expected_count:
        raise ValueError(
            f"Manifest entry count mismatch. "
            f"Expected: {expected_count}, "
            f"Actual: {actual_count}."
        )


def resolve_source_path(
    dataset_root: Path,
    relative_path: str
) -> Path:
    """Safely resolve a source file within the dataset root."""

    if not relative_path.strip():
        raise ValueError("Source filename cannot be empty.")

    normalized_path = relative_path.replace("\\", "/")

    windows_path = PureWindowsPath(normalized_path)

    if windows_path.anchor or normalized_path.startswith("/"):
        raise ValueError(
            f"Absolute or anchored source path is not allowed: "
            f"{relative_path}"
        )

    path_parts = normalized_path.split("/")

    for part in path_parts:

        if part in ("", ".", ".."):
            raise ValueError(
                f"Invalid source path component: "
                f"{relative_path}"
            )

        if part != part.strip() or part.endswith("."):
            raise ValueError(
                f"Invalid whitespace or trailing period: "
                f"{relative_path}"
            )

        if any(
            character in '<>:"|?*'
            or ord(character) < 32
            for character in part
        ):
            raise ValueError(
                f"Invalid character in source path: "
                f"{relative_path}"
            )

        if PureWindowsPath(part).is_reserved():
            raise ValueError(
                f"Reserved filename is not allowed: "
                f"{relative_path}"
            )

    resolved_path = (
        dataset_root.joinpath(*path_parts)
    ).resolve()

    if not resolved_path.is_relative_to(dataset_root):
        raise ValueError(
            f"Source path is outside the dataset root: "
            f"{relative_path}"
        )

    return resolved_path


def resolve_manifest_entries(
    dataset_root: Path,
    manifest_path: Path,
    entries: list[ManifestEntry]
) -> list[ResolvedManifestEntry]:
    """Resolve source paths and reject duplicate file references."""

    resolved_entries: list[ResolvedManifestEntry] = []

    seen_paths: dict[str, int] = {}

    manifest_key = (
        manifest_path.as_posix().casefold()
    )

    for entry in entries:

        source_path = resolve_source_path(
            dataset_root,
            entry.relative_path
        )

        path_key = source_path.as_posix().casefold()

        if path_key == manifest_key:
            raise ValueError(
                f"Manifest cannot reference itself at "
                f"line {entry.line_number}."
            )

        if path_key in seen_paths:
            raise ValueError(
                f"Duplicate resolved source path at "
                f"line {entry.line_number}: "
                f"{entry.relative_path}. "
                f"First referenced at line "
                f"{seen_paths[path_key]}."
            )

        seen_paths[path_key] = entry.line_number

        resolved_entries.append(
            ResolvedManifestEntry(
                relative_path=entry.relative_path,
                absolute_path=source_path,
                expected_sha256=entry.expected_sha256,
                line_number=entry.line_number
            )
        )

    return resolved_entries


def calculate_sha256(
    file_path: Path,
    chunk_size: int = 1024 * 1024
) -> str:
    """Calculate SHA-256 without loading the entire file into memory."""

    if chunk_size <= 0:
        raise ValueError(
            "Chunk size must be greater than zero."
        )

    sha256_hash = hashlib.sha256()

    with file_path.open("rb") as source_file:

        while chunk := source_file.read(chunk_size):

            sha256_hash.update(chunk)

    return sha256_hash.hexdigest()


def validate_file_integrity(
    entry: ResolvedManifestEntry
) -> FileValidationResult:
    """Validate a source file against its expected SHA-256 checksum."""

    actual_sha256 = None
    file_size_bytes = None

    try:
        file_metadata = entry.absolute_path.stat()

        if not stat.S_ISREG(file_metadata.st_mode):

            status = "INVALID_FILE"
            message = "Source path is not a regular file."

        elif file_metadata.st_nlink > 1:

            status = "INVALID_FILE"
            message = "Hard-linked source files are not allowed."

        else:
            file_size_bytes = file_metadata.st_size

            actual_sha256 = calculate_sha256(
                entry.absolute_path
            )

            final_metadata = entry.absolute_path.stat()

            if (
                file_metadata.st_size
                != final_metadata.st_size
                or file_metadata.st_mtime_ns
                != final_metadata.st_mtime_ns
                or file_metadata.st_ino
                != final_metadata.st_ino
                or file_metadata.st_dev
                != final_metadata.st_dev
            ):
                status = "ERROR"
                message = "Source file changed during validation."

            elif actual_sha256 == entry.expected_sha256:

                status = "PASS"
                message = "SHA-256 checksum matched."

            else:
                status = "FAIL"
                message = "SHA-256 checksum mismatch."

    except FileNotFoundError:

        status = "MISSING"
        message = "Source file does not exist."

    except OSError as exc:

        status = "ERROR"
        message = f"File processing error: {exc}"

    return FileValidationResult(
        relative_path=entry.relative_path,
        expected_sha256=entry.expected_sha256,
        actual_sha256=actual_sha256,
        file_size_bytes=file_size_bytes,
        status=status,
        message=message
    )

def validate_all_files(
    entries: list[ResolvedManifestEntry]
) -> list[FileValidationResult]:
    """Validate all source files referenced in the manifest."""

    results: list[FileValidationResult] = []

    for entry in entries:

        result = validate_file_integrity(entry)

        results.append(result)

        print(
            f"[{result.status}] "
            f"{result.relative_path} - "
            f"{result.message}"
        )

    return results


def print_validation_summary(
    results: list[FileValidationResult]
) -> bool:
    """Print file integrity results and return overall status."""

    total_files = len(results)

    passed_files = sum(
        result.status == "PASS"
        for result in results
    )

    failed_files = total_files - passed_files

    total_bytes = sum(
        result.file_size_bytes or 0
        for result in results
    )

    success_rate = (
        passed_files / total_files * 100
        if total_files else 0
    )

    print("=" * 65)
    print("FILE INTEGRITY VALIDATION SUMMARY")
    print("=" * 65)

    print(f"Total files     : {total_files}")
    print(f"Passed files    : {passed_files}")
    print(f"Failed files    : {failed_files}")

    for status in (
        "FAIL",
        "MISSING",
        "INVALID_FILE",
        "ERROR"
    ):
        count = sum(
            result.status == status
            for result in results
        )

        print(f"{status:<16}: {count}")

    print(f"File size total : {total_bytes:,} bytes")
    print(f"Success rate    : {success_rate:.2f}%")

    overall_passed = (
        total_files > 0 and failed_files == 0
    )

    print("-" * 65)

    if overall_passed:

        print("MANIFEST FILE INTEGRITY VALIDATION PASSED")

    else:

        print("MANIFEST FILE INTEGRITY VALIDATION FAILED")

    return overall_passed



def main() -> int:
    """Entry point for the source integrity validation framework."""

    args = parse_arguments()

    print("=" * 65)
    print("SOURCE DATASET INTEGRITY VALIDATION")
    print("=" * 65)

    print(f"Dataset root   : {args.dataset_root}")
    print(f"Manifest       : {args.manifest}")
    print(f"Expected count : {args.expected_count}")
    print(f"Report path    : {args.report_path}")

    print("-" * 65)

    try:
        dataset_root = validate_dataset_root(
            args.dataset_root
        )

        print("[PASS] Dataset root validation")

        manifest_path = validate_manifest(
            dataset_root,
            args.manifest
        )

        print("[PASS] Manifest validation")

        entries = parse_manifest(manifest_path)

        print("[PASS] Manifest parsing")
        print("[PASS] Exact duplicate entry validation")
        print(f"Manifest entries: {len(entries)}")

        validate_entry_count(
            entries,
            args.expected_count
        )

        if args.expected_count is not None:
            print("[PASS] Expected entry count validation")
        else:
            print("[SKIP] Expected entry count not supplied")

        resolved_entries = resolve_manifest_entries(
            dataset_root,
            manifest_path,
            entries
        )

        print("[PASS] Safe source path resolution")
        print("[PASS] Normalized duplicate path validation")

        print(
            f"Resolved source paths: "
            f"{len(resolved_entries)}"
        )

        print("=" * 65)
        print("INDIVIDUAL FILE INTEGRITY VALIDATION")
        print("=" * 65)

        results = validate_all_files(
            resolved_entries
        )

        overall_passed = print_validation_summary(
            results
        )

        if args.report_path is not None:
            print(
                "[WARNING] JSON report generation "
                "is not implemented yet."
            )

        return 0 if overall_passed else 1

    except (OSError, ValueError, RuntimeError) as exc:

        print(f"[FAIL] {exc}")

        return 1



if __name__ == "__main__":
    raise SystemExit(main())
