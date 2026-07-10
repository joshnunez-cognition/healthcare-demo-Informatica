"""FDA Leave extract pipeline (migrated from Informatica ``XML/FDA_Leave``).

The legacy PowerCenter workflow ``Dom_dev`` orchestrates ten sessions that
verify the inbound ITAS/TATRAN file, resolve the CPM/pay calendar, load the
TATRAN table, route reference-data errors, build the ``12``/``200``-series
insert rows, write the fixed-width FDA output file, update the CPM cycle table
and build notification counters/email.

This package re-implements the *transformations* as pure PySpark functions and
models every persistent effect (database writes, flat-file writes, email,
file transfer) as an explicit :mod:`write plan <...write_plan>` plus thin
:mod:`adapters <...adapters>`.  Nothing in the transformation layer performs
I/O, which keeps the logic unit-testable with synthetic DataFrames.
"""

from healthcare_etl.pipelines.fda_leave import (
    calendar,
    config,
    counters,
    cycle,
    error_counter,
    formatting,
    insert_200,
    layouts,
    load_tatran,
    output_file,
    parsing,
    verify_file,
    write_plan,
)

__all__ = [
    "calendar",
    "config",
    "counters",
    "cycle",
    "error_counter",
    "formatting",
    "insert_200",
    "layouts",
    "load_tatran",
    "output_file",
    "parsing",
    "verify_file",
    "write_plan",
]
