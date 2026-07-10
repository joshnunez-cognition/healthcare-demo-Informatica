"""PySpark migration of the Informatica ``wf_CPM_AFPS`` workflow.

The package mirrors the 17 PowerCenter mappings exported in ``XML/CPM_AFPS``:

===============================  =========================================
Mapping                          Module
===============================  =========================================
0010 / 0025 calendar             :mod:`.calendar`
0050 cycle-table update          :mod:`.cycle`
0100 data separation             :mod:`.data_separate`
0200 debridge to feeder flat     :mod:`.debridge`
0300 gross expenditure report    :mod:`.gross_expenditure`
0400 crossfoot errors            :mod:`.crossfoot`
0500 / 0600 / 0900 messages      :mod:`.messages`
0700-0820 counters / totals      :mod:`.counts`
0760 / 0860 concat, 1000 send    :mod:`.adapters` (side effects)
orchestration / write plan       :mod:`.orchestration`
===============================  =========================================

Transform functions are pure (DataFrame in / DataFrame out); all side effects
(file writes, concatenation, report delivery) go through the adapters in
:mod:`.adapters` and are wired together by :func:`.orchestration.run_pipeline`.
"""

from __future__ import annotations

from .orchestration import (
    CpmAfpsConfig,
    CpmAfpsResult,
    CpmAfpsSources,
    run_pipeline,
)

__all__ = [
    "CpmAfpsConfig",
    "CpmAfpsResult",
    "CpmAfpsSources",
    "run_pipeline",
]
