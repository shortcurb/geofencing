"""Prometheus metrics of the geofence calculator, served at `GET /metrics`.

The tuvok-monitoring repository's Prometheus scrapes them. Labels hold only
fixed values: never a fence or a vehicle, of which there can be thousands.

Counts and catalog state already kept for `/health` are read at scrape time
by `CalculatorCollector`, so the two always agree.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from prometheus_client import Histogram, disable_created_metrics
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.registry import Collector

# Skip the extra *_created series per counter; nothing reads them.
disable_created_metrics()

EVALUATION_SECONDS = Histogram(
    "geofence_calculator_evaluation_seconds",
    "Time to read one telemetry message, evaluate it and hand its event to the "
    "publisher. One thread does this, so it limits messages per second.",
    buckets=(0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5),
)
DELAY_SECONDS = Histogram(
    "geofence_calculator_delay_seconds",
    "Time from a location being observed to its membership event being published, "
    "delays before tuvok received it included.",
    buckets=(1, 2, 5, 10, 20, 30, 60, 120, 300, 900, 3600, 6 * 3600, 86400),
)


class CalculatorCollector(Collector):
    """Export the calculator's counts and catalog state.

    `state` returns `(counts, catalog health)`, or None before the service has
    started; nothing is exported then.
    """

    def __init__(
        self,
        state: Callable[[], tuple[Mapping[str, int], Mapping[str, Any]] | None],
        outcomes: Iterable[str],
    ) -> None:
        self.state = state
        self.outcomes = tuple(outcomes)

    def describe(self) -> Iterable[Any]:
        return self._families()

    def collect(self) -> Iterable[Any]:
        state = self.state()
        if state is None:
            return []
        counts, catalog = state
        messages, fences, checked = families = self._families()
        # Every outcome from the start, so a first failure shows as an increase.
        for outcome in self.outcomes:
            messages.add_metric([outcome], counts.get(outcome, 0))
        fences.add_metric(["active"], catalog["fences"])
        fences.add_metric(["skipped"], catalog["skipped_fences"])
        checked_at = catalog["checked_at"] or catalog["loaded_at"]
        if checked_at is not None:
            checked.add_metric([], checked_at)
        return families

    @staticmethod
    def _families() -> tuple[CounterMetricFamily, GaugeMetricFamily, GaugeMetricFamily]:
        return (
            CounterMetricFamily(
                "geofence_calculator_messages",
                "Telemetry messages handled. A message is counted at each step it "
                "reaches: received, then evaluated (in_fences if inside any) and "
                "published; or invalid, errors or publish_failed.",
                labels=["outcome"],
            ),
            GaugeMetricFamily(
                "geofence_calculator_fences",
                "Active fences in the catalog: in use (active), or not enforced "
                "because their shape could not be built (skipped).",
                labels=["state"],
            ),
            GaugeMetricFamily(
                "geofence_calculator_catalog_checked_timestamp_seconds",
                "When the calculator last successfully checked for fence changes.",
                labels=[],
            ),
        )
