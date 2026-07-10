"""EHRP-to-BIIS core flow, migrated from Informatica PowerCenter + Oracle SQL.

This package is a PySpark re-implementation of the recoverable business logic in
the legacy sources:

* ``XML/EHRP2BIIS_UPDATE``   - Informatica mapping that stages EHRP job rows into
  the ``NWK_ACTION_*`` / ``EHRP_RECS_TRACKING_TBL`` tables (see :mod:`.staging`).
* ``ehrp2biis_preload``      - ksh wrapper that runs ``step01`` (the staging load).
* ``ehrp2biis_afterload.sql``- post-load cleanup, historical promotion, cancelled
  action replacement and run counts (see :mod:`.transformations`).
* ``actstage_load``          - ksh wrapper that runs the ``action_stage_load`` proc.

Design constraints (see ``docs/pipelines/ehrp2biis.md``):

* Transformation functions are **pure**: they take PySpark ``DataFrame`` inputs
  plus explicit dates/config and return ``DataFrame`` outputs or explicit
  :class:`~healthcare_etl.pipelines.ehrp2biis.write_plan.WritePlan` objects. They
  never touch Oracle, the network, or global state.
* Opaque Oracle stored procedures cannot be faithfully reproduced in Spark, so
  they sit behind the injectable
  :class:`~healthcare_etl.pipelines.ehrp2biis.adapters.StoredProcedureAdapter`
  protocol and are documented as external compatibility dependencies.
* Orchestration (see :mod:`.orchestration`) sequences the pure transformations,
  write plans and stored-procedure calls in the same order as the legacy scripts.

The wider ``healthcare_etl`` package, Spark session fixture and generic I/O layer
are provided by a separate foundation workstream; this package only owns the
``ehrp2biis`` pipeline and depends on those pieces through narrow protocols.
"""

from .config import Ehrp2BiisConfig
from .write_plan import WriteMode, WritePlan

__all__ = ["Ehrp2BiisConfig", "WriteMode", "WritePlan"]
