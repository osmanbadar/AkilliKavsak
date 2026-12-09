from dataclasses import dataclass, field
import time
import uuid


@dataclass
class TlsState:
    active_plan: str = "fixed"
    last_change: float = float("-inf")
    high_count: dict = field(default_factory=lambda: {"NS": 0, "EW": 0})
    normal_count: dict = field(default_factory=lambda: {"NS": 0, "EW": 0})
    last_metrics: dict = field(default_factory=dict)


class DecisionEngine:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.state: dict[str, TlsState] = {}

    def _get_state(self, tls_id: str) -> TlsState:
        default_plan = self.cfg.get("plans", {}).get("default", "fixed")
        if tls_id not in self.state:
            self.state[tls_id] = TlsState(active_plan=default_plan)
        return self.state[tls_id]

    def level(self, m: dict) -> str:
        levels = self.cfg["levels"]
        q_cfg = levels["queue"]
        occ_cfg = levels["occupancy"]
        speed_low = levels["speed_low_mps"]

        q = m.get("avg_queue", 0.0) or 0.0
        occ = m.get("avg_occupancy", 0.0) or 0.0
        speed = m.get("avg_speed")

        high_by_queue = q >= q_cfg["high"]
        high_by_occ_speed = (
            occ >= occ_cfg["high"] and speed is not None and speed < speed_low
        )
        if high_by_queue or high_by_occ_speed:
            return "HIGH"

        if q >= q_cfg["medium"] or occ >= occ_cfg["medium"]:
            return "MEDIUM"

        return "LOW"