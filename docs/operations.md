# Operational scripts (`healthcare_etl.operations`)

This package modernizes the **non-Informatica operational scripts** that
surround the PySpark jobs. It replaces duplicated KornShell behavior with safe,
testable Python orchestration for PySpark job outputs.

> Scope: operational plumbing only (archive / remove / deliver). This package
> contains **no ETL or transformation logic**.

## What it replaces

| Legacy ksh script | Replacement |
| --- | --- |
| `Maintenance Scripts/archive_files` | `operations.archive.archive_files` |
| `Maintenance Scripts/remove_file` | `operations.remove.remove_file` |
| `Transfer Scripts/afps_transfer` | `TransferService` + `afps` profile |
| `Transfer Scripts/cdc_transfer` | `TransferService` + `cdc` profile |
| `Transfer Scripts/fda_transfer` | `TransferService` + `fda` profile |
| `Transfer Scripts/nih_cpm_transfer` | `TransferService` + `nih_cpm` profile |
| `Transfer Scripts/nih_les_transfer`, `Transfer Scripts/nih_transfer_les` | `TransferService` + `nih_les` profile |
| `Transfer Scripts/oig_transfer` | `TransferService` + `oig` profile |

Six near-identical transfer scripts collapse into **one** `TransferService`
driven by external configuration. Improvements over the shell versions:

- **No shell injection.** Everything uses `pathlib`; no `mv`, `rm`, `sftp`
  subprocesses or heredocs are ever spawned.
- **No hard-coded secrets.** Hosts, usernames, credentials, remote directories
  and email recipient lists live in **external configuration**, never in code.
- **No temporary debug files.** The legacy `nih_cpm_transfer` wrote
  `/tmp/test1`, `/tmp/test2`, `/tmp/test3`; the `/tmp/*.out` spool files are
  gone too. Results are returned as structured objects instead.
- **Explicit overwrite / retention behavior** for archival.
- **Structured, inspectable results** and pluggable notifications instead of
  relying on exit codes and inline `mailx`.

## Archive

```python
from healthcare_etl.operations import archive_files

result = archive_files(
    source_dir="/data/BIISINT/data/int/out/CPM",
    destination_dir="/data/BIISINT/archive",
    pay_period="05",
    overwrite=False,       # refuse to clobber existing archives by default
)
assert result.succeeded
for f in result.archived:
    print(f.source, "->", f.destination)   # e.g. claims.txt -> claims_P05.txt
```

Naming mirrors the legacy convention: `<stem>_P<pay_period>.txt`. Existing
destination files are recorded under `result.skipped` unless `overwrite=True`.

## Remove

```python
from healthcare_etl.operations import remove_file

result = remove_file("/data/BIISINT/data/int/out/CPM", "obsolete.txt")
```

The file name must be a plain name — path separators and `..` traversal are
rejected. Missing files are a success by default (`missing_ok=True`), matching
the legacy `[ -f ] && rm` behavior; pass `missing_ok=False` to make a missing
file a failure.

## Transfer

### Configuration (external)

No hosts / usernames / credentials / recipient lists are embedded in code. The
service is built from an external JSON document (parse TOML/YAML/env yourself
and pass a mapping to `load_config` if preferred):

```json
{
  "base_output_dir": "/data/BIISINT/data/int/out",
  "sftp": { "host": "<sftp-host>", "username": "<svc-account>", "port": 22 },
  "profiles": {
    "afps":    { "source_subdir": "CPM", "remote_dir": "/opt/app/jail/<afps>/outbound",    "recipients": ["<ops-dl>"] },
    "cdc":     { "source_subdir": "CPM", "remote_dir": "/opt/app/jail/<cdc>/outbound",     "recipients": ["<ops-dl>"] },
    "fda":     { "source_subdir": "CPM", "remote_dir": "/opt/app/jail/<fda>/outbound",     "recipients": ["<ops-dl>"] },
    "nih_cpm": { "source_subdir": "CPM", "remote_dir": "/opt/app/jail/<nih>/outbound",     "recipients": ["<ops-dl>"] },
    "nih_les": { "source_subdir": "LES", "remote_dir": "/opt/app/jail/<nih>/outbound",     "recipients": ["<ops-dl>"] },
    "oig":     { "source_subdir": "CPM", "remote_dir": "/opt/app/jail/<oig>/outbound",     "recipients": ["<ops-dl>"] }
  }
}
```

Each profile may include its own `"sftp"` block to override the shared one.
Supported destination keys: `afps`, `cdc`, `fda`, `nih_cpm`, `nih_les`, `oig`.

### Usage

```python
from healthcare_etl.operations import (
    DestinationKey, TransferService, load_config_from_file,
)

config = load_config_from_file("/etc/healthcare_etl/transfer.json")
service = TransferService(config)          # real Paramiko SFTP by default
result = service.transfer(DestinationKey.AFPS, "payload.txt")

if result.succeeded:
    print(result.remote_path, result.metadata)
```

Delivery is expressed through the `SFTPClient` protocol and an injectable
factory, so tests (and dry runs) substitute a fake and never open a real
connection. Notifications go through the `Notifier` protocol; the default
`LoggingNotifier` never sends email. Provide an email-sending `Notifier`
implementation in the deployment when real notifications are required.

### CLI

```
python -m healthcare_etl.operations.cli archive  <src> <dest> <pay_period> [--overwrite]
python -m healthcare_etl.operations.cli remove   <dir> <filename> [--require-exists]
python -m healthcare_etl.operations.cli transfer <destination> <filename> --config <path>
```

Exit codes: `0` success, `1` operational failure (missing source file, adapter
error), `2` usage / argument error. The usage-error-on-missing-filename
behavior of the legacy scripts is preserved via `argparse`.

## Testing

Tests live in `tests/operations/` and rely on in-memory fakes
(`FakeSFTPClient`, `CollectingNotifier`): **no test sends email or opens an
SFTP connection.** They cover missing files, archive naming, deletion,
path-traversal rejection, every destination profile, successful transfers, and
adapter connect/put failures.

```bash
python -m pytest tests/operations -q
```

## Deployment gaps / follow-ups

- A real email-sending `Notifier` (e.g. SMTP) is not included; wire one up in
  the deployment and pass it to `TransferService`.
- `paramiko` is an optional runtime dependency, imported lazily and only used
  for real transfers; declare it in the shared packaging.
- Populate the external transfer configuration with the real host, service
  account, remote directories and recipient distribution lists (kept out of
  version control).
- The legacy ksh scripts under `Maintenance Scripts/` and `Transfer Scripts/`
  are owned by another workstream and are intentionally left untouched here;
  they should be decommissioned once this package is deployed.
