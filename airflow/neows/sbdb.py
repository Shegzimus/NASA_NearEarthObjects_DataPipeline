"""Orbital elements for every known NEO, in one request to JPL's SBDB Query API (no key needed)."""

from __future__ import annotations

from datetime import date

import pandas as pd
import requests

from neows.parse import designation_key

SBDB_URL = "https://ssd-api.jpl.nasa.gov/sbdb_query.api"
FIELDS = ["spkid", "full_name", "epoch", "e", "a", "i", "om", "w", "ma", "class", "pha", "diameter"]

ORBIT_COLUMNS = [
    "spkid",
    "full_name",
    "designation",
    "epoch_jd",
    "e",
    "a_au",
    "i_deg",
    "om_deg",
    "w_deg",
    "ma_deg",
    "orbit_class",
    "is_pha",
    "diameter_km",
    "snapshot_date",
]


def fetch_neo_elements(session: requests.Session | None = None, timeout: float = 180) -> dict:
    session = session or requests.Session()
    resp = session.get(
        SBDB_URL,
        params={"fields": ",".join(FIELDS), "sb-group": "neo", "sb-kind": "a"},
        timeout=timeout,
    )
    resp.raise_for_status()
    return resp.json()


def parse_elements(payload: dict, snapshot_date: date) -> pd.DataFrame:
    raw = pd.DataFrame(payload["data"], columns=payload["fields"])
    num = lambda col: pd.to_numeric(raw[col], errors="coerce")  # noqa: E731
    df = pd.DataFrame(
        {
            "spkid": raw["spkid"].astype(str),
            "full_name": raw["full_name"].str.strip(),
            "designation": raw["full_name"].map(designation_key),
            "epoch_jd": num("epoch"),
            "e": num("e"),
            "a_au": num("a"),
            "i_deg": num("i"),
            "om_deg": num("om"),
            "w_deg": num("w"),
            "ma_deg": num("ma"),
            "orbit_class": raw["class"],
            "is_pha": raw["pha"].eq("Y"),
            "diameter_km": num("diameter"),
            "snapshot_date": snapshot_date,
        },
        columns=ORBIT_COLUMNS,
    )
    return df.drop_duplicates("designation").reset_index(drop=True)
