"""factory_core: the reusable observability template behind every adapter.

Pipeline: simulator -> metrics registry -> ingestion (cardinality caps)
-> tiered time-series storage -> PromQL-subset query engine -> alerts
-> static dashboard export / HTTP query API.

Standard library only, so a vendored copy runs anywhere Python 3.10+ does.
"""

VERSION = "0.3.0"
