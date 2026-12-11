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
    def _build_command(
        self,
        m: dict,
        st: TlsState,
        grp: str,
        target_plan: str,
        lvl: str,
        reason: str,
    ) -> dict:
        prev_plan = st.active_plan
        st.active_plan = target_plan
        st.last_change = float(m["window_end"])
        return {
            "command_id": uuid.uuid4().hex[:8],
            "run_id": m.get("run_id", "unknown"),
            "tls_id": m["tls_id"],
            "program_id": target_plan,
            "previous_program": prev_plan,
            "approach_group": grp,
            "level": lvl,
            "reason": reason,
            "avg_queue": m.get("avg_queue"),
            "avg_occupancy": m.get("avg_occupancy"),
            "window_end": m["window_end"],
            "max_produced_at": m.get("max_produced_at"),
            "decided_at": time.time(),
        }

    def on_metrics(self, m: dict) -> dict | None:
        tls_id = m["tls_id"]
        grp = m["approach_group"]
        st = self._get_state((m.get("run_id"), tls_id))
        lvl = self.level(m)

        st.last_metrics[grp] = m

        if lvl == "HIGH":
            st.high_count[grp] = st.high_count.get(grp, 0) + 1
        else:
            st.high_count[grp] = 0

        q_cfg = self.cfg["levels"]["queue"]
        occ_cfg = self.cfg["levels"]["occupancy"]
        q = m.get("avg_queue", 0.0) or 0.0
        occ = m.get("avg_occupancy", 0.0) or 0.0
        is_normal = (q < q_cfg["high_exit"]) and (occ < occ_cfg["high_exit"])

        if is_normal:
            st.normal_count[grp] = st.normal_count.get(grp, 0) + 1
        else:
            st.normal_count[grp] = 0

        dec_cfg = self.cfg["decision"]
        req_high = dec_cfg["consecutive_high"]
        req_norm = dec_cfg["consecutive_normal"]
        min_interval = dec_cfg["min_interval_s"]
        plans = self.cfg["plans"]
        now_sim = float(m["window_end"])
        interval_ok = (now_sim - st.last_change) >= min_interval

        # 1. Öncelik planına geçiş adayları
        candidates = []
        for g, target in [("NS", plans["NS"]), ("EW", plans["EW"])]:
            if (
                st.high_count.get(g, 0) >= req_high
                and st.active_plan != target
                and interval_ok
            ):
                g_msg = st.last_metrics.get(g, m)
                candidates.append((g_msg.get("avg_queue", 0.0) or 0.0, g, target, g_msg))

        if candidates:
            candidates.sort(key=lambda x: x[0], reverse=True)
            _, chosen_grp, chosen_plan, chosen_msg = candidates[0]
            cnt = st.high_count[chosen_grp]
            return self._build_command(
                chosen_msg,
                st,
                chosen_grp,
                chosen_plan,
                "HIGH",
                f"{chosen_grp} HIGH x{cnt}",
            )

        # 2. Öncelik planından varsayılan plana (hysteresis) dönüş
        default_plan = plans.get("default", "fixed")
        reverse_map = {plans["NS"]: "NS", plans["EW"]: "EW"}
        if st.active_plan in reverse_map and interval_ok:
            active_grp = reverse_map[st.active_plan]
            if st.normal_count.get(active_grp, 0) >= req_norm:
                norm_msg = st.last_metrics.get(active_grp, m)
                cnt = st.normal_count[active_grp]
                return self._build_command(
                    norm_msg,
                    st,
                    active_grp,
                    default_plan,
                    "LOW",
                    f"{active_grp} normal x{cnt} -> {default_plan}",
                )

        return None