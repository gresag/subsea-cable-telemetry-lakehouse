import json
import random

import numpy as np

from src.producers.ais_vessel_producer import (
    generate_ais_frame,
    get_seg02_anchor_point,
    inject_malformed_ais,
)
from src.producers.das_telemetry_producer import (
    generate_das_frame,
    inject_malformed_das,
    load_cable_markers,
)


def test_load_cable_markers_returns_five_segments() -> None:
    markers = load_cable_markers()
    assert len(markers) == 5
    for marker in markers:
        assert -90.0 <= marker["cable_lat"] <= 90.0
        assert -180.0 <= marker["cable_lon"] <= 180.0
        assert marker["cable_km"] > 0.0


def test_das_frame_normal_and_drag_scenarios() -> None:
    markers = {m["cable_segment_id"]: m for m in load_cable_markers()}
    rng = np.random.default_rng(7)

    normal_frame = generate_das_frame(
        markers["NORNED-SEG-02"], elapsed_sec=5, np_rng=rng
    )
    normal_z = (
        normal_frame["rms_energy"] - normal_frame["baseline_mean"]
    ) / normal_frame["baseline_std"]
    assert normal_z < 3.5

    drag_frame = generate_das_frame(
        markers["NORNED-SEG-02"], elapsed_sec=20, np_rng=rng
    )
    drag_z = (drag_frame["rms_energy"] - drag_frame["baseline_mean"]) / drag_frame[
        "baseline_std"
    ]
    assert drag_z > 3.5


def test_ais_drag_vessel_decelerates_during_spike_window() -> None:
    anchor_lat, anchor_lon = get_seg02_anchor_point()
    vessel = {
        "mmsi": "211458900",
        "vessel_name": "MV NORDIC TRADER",
        "vessel_type": "Cargo",
        "role": "DRAG_THREAT",
    }

    cruising = generate_ais_frame(
        vessel, elapsed_sec=5, anchor_lat=anchor_lat, anchor_lon=anchor_lon
    )
    dragging = generate_ais_frame(
        vessel, elapsed_sec=20, anchor_lat=anchor_lat, anchor_lon=anchor_lon
    )

    assert len(dragging["mmsi"]) == 9
    assert cruising["sog_knots"] > 3.5
    assert dragging["sog_knots"] < 3.5


def test_malformed_injectors_produce_invalid_frames() -> None:
    rng = random.Random(123)
    markers = load_cable_markers()
    das_sample = generate_das_frame(
        markers[0], elapsed_sec=1, np_rng=np.random.default_rng(1)
    )
    anchor_lat, anchor_lon = get_seg02_anchor_point()
    ais_sample = generate_ais_frame(
        {
            "mmsi": "211458900",
            "vessel_name": "TEST",
            "vessel_type": "Cargo",
            "role": "DRAG_THREAT",
        },
        elapsed_sec=1,
        anchor_lat=anchor_lat,
        anchor_lon=anchor_lon,
    )

    corrupt_das = [inject_malformed_das(das_sample, rng) for _ in range(20)]
    corrupt_ais = [inject_malformed_ais(ais_sample, rng) for _ in range(20)]

    assert any(not _is_valid_json(x) for x in corrupt_das)
    assert any(not _is_valid_json(x) for x in corrupt_ais)


def _is_valid_json(raw: str) -> bool:
    try:
        json.loads(raw)
        return True
    except json.JSONDecodeError:
        return False
