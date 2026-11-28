"""Where on Earth was an asteroid directly overhead at closest approach?

Two-body (Keplerian) propagation of JPL's osculating elements to the approach time, then
asteroid-minus-Earth in the equatorial frame, then RA/Dec -> sub-point on the globe.
Planetary perturbations are ignored, so each result is checked against NeoWs' own miss distance.
"""

from __future__ import annotations

import warnings

import numpy as np
import pandas as pd

K_GAUSS = 0.01720209895  # Gaussian gravitational constant, rad/day (AU^1.5)
OBLIQUITY = np.radians(23.4392911)  # J2000 mean obliquity
AU_KM = 149_597_870.7
UNIX_EPOCH_JD = 2440587.5
LD_KM = 384_400.0  # mean Earth-Moon distance ("lunar distance")

# Flyby path sampling: every 6 hours from 3 days before to 3 days after closest approach.
PATH_OFFSETS_HOURS = np.arange(-72, 73, 6)

QUALITY_GOOD_PCT = 5.0
QUALITY_ROUGH_PCT = 25.0


def solve_kepler(mean_anomaly: np.ndarray, e: np.ndarray, iters: int = 60) -> np.ndarray:
    """Vectorised Newton solution of Kepler's equation E - e sin E = M (elliptical orbits)."""
    m = np.mod(mean_anomaly + np.pi, 2 * np.pi) - np.pi
    ecc = np.where(e < 0.8, m + e * np.sin(m), np.pi * np.sign(m + 1e-12))
    for _ in range(iters):
        delta = (ecc - e * np.sin(ecc) - m) / (1 - e * np.cos(ecc))
        ecc = ecc - delta
        if np.max(np.abs(delta)) < 1e-12:
            break
    return ecc


def heliocentric_equatorial(a, e, inc_deg, om_deg, w_deg, ma_deg, epoch_jd, t_jd) -> np.ndarray:
    """Heliocentric position (AU, shape (N, 3)) in the equatorial J2000 frame."""
    a, e = np.asarray(a, float), np.asarray(e, float)
    inc, om, w = (np.radians(np.asarray(v, float)) for v in (inc_deg, om_deg, w_deg))
    mean_anom = np.radians(np.asarray(ma_deg, float)) + K_GAUSS / a**1.5 * (
        np.asarray(t_jd, float) - np.asarray(epoch_jd, float)
    )
    ecc_anom = solve_kepler(mean_anom, e)
    xo = a * (np.cos(ecc_anom) - e)
    yo = a * np.sqrt(1 - e**2) * np.sin(ecc_anom)

    cw, sw, co, so, ci, si = np.cos(w), np.sin(w), np.cos(om), np.sin(om), np.cos(inc), np.sin(inc)
    x = (co * cw - so * sw * ci) * xo + (-co * sw - so * cw * ci) * yo
    y = (so * cw + co * sw * ci) * xo + (-so * sw + co * cw * ci) * yo
    z = (sw * si) * xo + (cw * si) * yo

    ce, se = np.cos(OBLIQUITY), np.sin(OBLIQUITY)
    return np.column_stack([x, y * ce - z * se, y * se + z * ce])


def earth_heliocentric(t_jd: np.ndarray) -> np.ndarray:
    """Earth's heliocentric ICRS position in AU, shape (N, 3), via astropy's built-in ephemeris."""
    from astropy.coordinates import get_body_barycentric
    from astropy.time import Time

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # ERFA "dubious year" for near-future dates
        t = Time(np.asarray(t_jd, float), format="jd", scale="utc")
        earth = get_body_barycentric("earth", t)
        sun = get_body_barycentric("sun", t)
    return (earth - sun).xyz.to_value("au").T


def gmst_deg(t_jd: np.ndarray) -> np.ndarray:
    """Greenwich mean sidereal time in degrees (UT1 ~ UTC: < 0.004 deg error)."""
    return np.mod(280.46061837 + 360.98564736629 * (np.asarray(t_jd, float) - 2451545.0), 360.0)


def quality_label(error_pct: float) -> str:
    if not np.isfinite(error_pct):
        return "poor"
    if error_pct < QUALITY_GOOD_PCT:
        return "good"
    if error_pct < QUALITY_ROUGH_PCT:
        return "rough"
    return "poor"


def _to_jd(ts_col) -> np.ndarray:
    ts = pd.to_datetime(ts_col, utc=True)
    # normalise to ns resolution first: pandas >= 3 may store datetimes at µs resolution
    return (ts.dt.as_unit("ns").astype("int64").to_numpy() / 1e9) / 86400.0 + UNIX_EPOCH_JD


def _sky_position(d: pd.DataFrame, t_jd: np.ndarray, frame_gmst_deg: np.ndarray):
    """Geocentric (lat, lon, distance_au) of each row's asteroid at `t_jd`.

    Longitude is right ascension minus `frame_gmst_deg`. Passing the sidereal time of the sample
    itself gives the overhead point at that instant. Passing a fixed sidereal time keeps every sample
    in one non-rotating (sky) frame.
    """
    helio = heliocentric_equatorial(
        d["a_au"], d["e"], d["i_deg"], d["om_deg"], d["w_deg"], d["ma_deg"], d["epoch_jd"], t_jd
    )
    geo = helio - earth_heliocentric(t_jd)
    dist_au = np.linalg.norm(geo, axis=1)
    lat = np.degrees(np.arcsin(geo[:, 2] / dist_au))
    ra = np.degrees(np.arctan2(geo[:, 1], geo[:, 0]))
    lon = np.mod(ra - frame_gmst_deg + 180.0, 360.0) - 180.0
    return lat, lon, dist_au


def compute_flyby_paths(
    df: pd.DataFrame, offsets_hours: np.ndarray = PATH_OFFSETS_HOURS
) -> np.ndarray:
    """Each approach's trajectory past Earth, shape (N, K, 3): lat, lon, distance in lunar distances.

    Samples run from 3 days before to 3 days after closest approach. They are expressed in the sky
    frame frozen at the moment of closest approach (fixed sidereal time). The sample at offset 0
    therefore coincides with `compute_subpoints`, and the path shows the true straight-ish line the
    asteroid travels through space. Using an Earth-fixed frame instead would wind every path into a
    spiral, because the planet rotates underneath.
    Rows must hold valid elliptical elements (as returned by the geo join).
    """
    n, k = len(df), len(offsets_hours)
    if n == 0:
        return np.empty((0, k, 3))
    t0 = _to_jd(df["approach_ts_utc"])
    t = (t0[:, None] + offsets_hours[None, :] / 24.0).ravel()
    rep = df.loc[df.index.repeat(k)].reset_index(drop=True)
    frame = np.repeat(gmst_deg(t0), k)
    lat, lon, dist_au = _sky_position(rep, t, frame)
    return np.stack([lat, lon, dist_au * AU_KM / LD_KM], axis=1).reshape(n, k, 3)


def compute_subpoints(df: pd.DataFrame) -> pd.DataFrame:
    """Compute overhead lat/lon for rows holding orbit elements and an approach timestamp.

    Required columns: asteroid_id, approach_ts_utc, miss_distance_km, epoch_jd, e, a_au,
    i_deg, om_deg, w_deg, ma_deg. Rows with unusable orbits (e >= 1, missing values) are dropped.
    """
    cols = ["epoch_jd", "e", "a_au", "i_deg", "om_deg", "w_deg", "ma_deg"]
    d = df.dropna(subset=cols + ["approach_ts_utc"]).copy()
    d = d[(d["e"] >= 0) & (d["e"] < 1) & (d["a_au"] > 0)]
    out_cols = [
        "asteroid_id",
        "approach_ts_utc",
        "lat",
        "lon",
        "geo_distance_km",
        "distance_error_pct",
        "position_quality",
    ]
    if d.empty:
        return pd.DataFrame(columns=out_cols)

    t_jd = _to_jd(d["approach_ts_utc"])
    lat, lon, dist_au = _sky_position(d, t_jd, gmst_deg(t_jd))

    dist_km = dist_au * AU_KM
    miss = d["miss_distance_km"].to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        err = np.abs(dist_km - miss) / miss * 100.0

    return pd.DataFrame(
        {
            "asteroid_id": d["asteroid_id"].to_numpy(),
            "approach_ts_utc": d["approach_ts_utc"].to_numpy(),
            "lat": lat,
            "lon": lon,
            "geo_distance_km": dist_km,
            "distance_error_pct": err,
            "position_quality": [quality_label(x) for x in err],
        },
        columns=out_cols,
    )
