from logic import DecisionEngine


def sample_cfg():
    return {
        "levels": {
            "queue": {"medium": 6, "high": 12, "high_exit": 8},
            "occupancy": {"medium": 0.25, "high": 0.45, "high_exit": 0.35},
            "speed_low_mps": 3.0,
        },
        "decision": {
            "consecutive_high": 3,
            "consecutive_normal": 3,
            "min_interval_s": 60,
        },
        "plans": {
            "default": "fixed",
            "NS": "ns_priority",
            "EW": "ew_priority",
        },
    }


def test_level_high_by_queue():
    eng = DecisionEngine(sample_cfg())
    assert eng.level({"avg_queue": 13, "avg_occupancy": 0.1, "avg_speed": 10.0}) == "HIGH"


def test_level_high_by_occupancy_and_speed():
    eng = DecisionEngine(sample_cfg())
    assert eng.level({"avg_queue": 4, "avg_occupancy": 0.5, "avg_speed": 2.0}) == "HIGH"


def test_level_null_speed():
    eng = DecisionEngine(sample_cfg())
    assert eng.level({"avg_queue": 3, "avg_occupancy": 0.5, "avg_speed": None}) == "MEDIUM"