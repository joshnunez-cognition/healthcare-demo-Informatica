"""Domain pipeline package.

Each legacy Informatica exchange becomes a self-contained module under this
package (for example ``pseudossn``, ``cpm``, ``les``, ``pay_calendar``,
``comptime``, ``fda_leave``, ``ehrp2biis_update``). Those modules are owned by
separate migration workstreams and are intentionally NOT implemented here.

A domain module is expected to expose a ``run(spark, config)`` entry point that
composes the shared helpers from :mod:`healthcare_etl.io` and
:mod:`healthcare_etl.runtime`, keeping transformation logic pure and pushing all
IO to the runtime foundation.
"""

from __future__ import annotations

__all__: list[str] = []
