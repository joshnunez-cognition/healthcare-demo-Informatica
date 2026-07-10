"""Command line entry points for operational tasks.

Preserves the useful CLI validation and exit semantics of the legacy scripts
(usage message + non-zero exit when the required file argument is missing)
while dropping the temporary debug files and duplicated scripts.

Exit codes:
    0  success
    1  operational failure (missing source file, transfer/adapter error, ...)
    2  usage / argument error
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from healthcare_etl.operations.archive import archive_files
from healthcare_etl.operations.config import DestinationKey, load_config_from_file
from healthcare_etl.operations.remove import remove_file
from healthcare_etl.operations.transfer import TransferService

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="healthcare-etl-ops",
        description="Operational tasks for PySpark job outputs.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    archive = sub.add_parser("archive", help="archive files with a pay-period suffix")
    archive.add_argument("source_dir")
    archive.add_argument("destination_dir")
    archive.add_argument("pay_period")
    archive.add_argument("--pattern", default="*")
    archive.add_argument("--suffix", default=".txt")
    archive.add_argument("--overwrite", action="store_true")

    remove = sub.add_parser("remove", help="remove a single file from a directory")
    remove.add_argument("input_dir")
    remove.add_argument("filename")
    remove.add_argument(
        "--require-exists",
        action="store_true",
        help="fail (exit 1) when the file does not exist",
    )

    transfer = sub.add_parser("transfer", help="transfer a file to a destination profile")
    transfer.add_argument(
        "destination",
        choices=[k.value for k in DestinationKey],
    )
    transfer.add_argument("filename")
    transfer.add_argument(
        "--config",
        required=True,
        help="path to the external transfer configuration (JSON)",
    )

    return parser


def _run_archive(args: argparse.Namespace) -> int:
    result = archive_files(
        args.source_dir,
        args.destination_dir,
        args.pay_period,
        pattern=args.pattern,
        suffix=args.suffix,
        overwrite=args.overwrite,
    )
    for archived in result.archived:
        print(f"archived {archived.source} -> {archived.destination}")
    for skipped in result.skipped:
        print(f"skipped {skipped.source}: {skipped.reason}", file=sys.stderr)
    for error in result.errors:
        print(f"error {error.source}: {error.reason}", file=sys.stderr)
    return EXIT_SUCCESS if result.succeeded else EXIT_FAILURE


def _run_remove(args: argparse.Namespace) -> int:
    result = remove_file(
        args.input_dir,
        args.filename,
        missing_ok=not args.require_exists,
    )
    stream = sys.stdout if result.succeeded else sys.stderr
    print(result.message, file=stream)
    return EXIT_SUCCESS if result.succeeded else EXIT_FAILURE


def _run_transfer(args: argparse.Namespace) -> int:
    config = load_config_from_file(args.config)
    service = TransferService(config)
    result = service.transfer(DestinationKey(args.destination), args.filename)
    stream = sys.stdout if result.succeeded else sys.stderr
    print(result.message, file=stream)
    return EXIT_SUCCESS if result.succeeded else EXIT_FAILURE


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "archive":
        return _run_archive(args)
    if args.command == "remove":
        return _run_remove(args)
    if args.command == "transfer":
        return _run_transfer(args)
    parser.error(f"unknown command: {args.command}")  # pragma: no cover
    return EXIT_USAGE  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
