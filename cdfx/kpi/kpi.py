"""
One KPI as the harness asks for it; kpi/metrics.py's kpi_payload turns
it into the ConfiguredKpi DataFlow takes. From flows/scenarios/base.py
in cai_langgraph_nifi_self_healing_pipeline, where scenarios declare
their KPIs this way.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Kpi:
    scenario: str
    kind: str                # connection | processor | system
    component: str           # the component's name; "" for system metrics
    metric: str              # logical metric, see kpi/metrics.py METRICS
    above: float | None = None
    below: float | None = None
    tolerance_seconds: int = 60
    alert: bool = True       # False: chart only
    good: str = "down"       # which direction is better: down | up
    primary: bool = True
    rollup: bool = False

    def __post_init__(self):
        if self.kind not in ("connection", "processor", "system"):
            raise ValueError(f"{self.scenario}: bad KPI kind {self.kind!r}")

        if self.alert and self.above is None and self.below is None:
            raise ValueError(f"{self.scenario}: an alerting KPI needs a threshold")

        if self.good not in ("down", "up"):
            raise ValueError(f"{self.scenario}: good must be 'down' or 'up'")

    @property
    def key(self) -> str:
        return f"{self.scenario}:{self.kind}:{self.component}:{self.metric}"
