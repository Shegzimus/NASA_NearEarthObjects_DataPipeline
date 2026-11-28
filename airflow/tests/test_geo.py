import numpy as np
import pandas as pd

from neows import geo


def test_kepler_solution_satisfies_equation():
    m = np.linspace(-3, 3, 50)
    for e in (0.0, 0.3, 0.9):
        ecc = geo.solve_kepler(m, np.full_like(m, e))
        np.testing.assert_allclose(ecc - e * np.sin(ecc), m, atol=1e-9)


def test_circular_orbit_at_epoch_points_along_x_axis():
    pos = geo.heliocentric_equatorial(
        [2.0], [0.0], [0.0], [0.0], [0.0], [0.0], [2460000.5], [2460000.5]
    )
    np.testing.assert_allclose(pos[0], [2.0, 0.0, 0.0], atol=1e-9)


def test_quarter_period_moves_a_quarter_turn():
    a = 1.5
    period = 2 * np.pi / (geo.K_GAUSS / a**1.5)
    pos = geo.heliocentric_equatorial([a], [0.0], [0.0], [0.0], [0.0], [0.0], [0.0], [period / 4])
    # ecliptic +y -> equatorial (y cos eps, y sin eps)
    np.testing.assert_allclose(
        pos[0], [0.0, a * np.cos(geo.OBLIQUITY), a * np.sin(geo.OBLIQUITY)], atol=1e-6
    )


def test_gmst_at_j2000():
    assert abs(geo.gmst_deg(np.array([2451545.0]))[0] - 280.46061837) < 1e-9


def test_quality_labels():
    assert [geo.quality_label(x) for x in (1, 10, 80, np.nan)] == ["good", "rough", "poor", "poor"]


def test_subpoints_skips_unusable_orbits_and_stays_in_range():
    base = dict(
        asteroid_id="1",
        approach_ts_utc=pd.Timestamp("2024-06-01 12:00", tz="UTC"),
        miss_distance_km=1e7,
        epoch_jd=2460400.5,
        e=0.3,
        a_au=1.2,
        i_deg=5.0,
        om_deg=100.0,
        w_deg=50.0,
        ma_deg=20.0,
    )
    df = pd.DataFrame(
        [base, {**base, "asteroid_id": "2", "e": 1.4}, {**base, "asteroid_id": "3", "e": np.nan}]
    )
    out = geo.compute_subpoints(df)
    assert out["asteroid_id"].tolist() == ["1"]
    assert -90 <= out.lat[0] <= 90 and -180 <= out.lon[0] < 180
