"""Where bidding zones are, by the outlines that entsoe-py comes with.

It has one for most current bidding zones, but not for a country that is split into several.
"""

from __future__ import annotations

import json
from math import cos, radians
from pathlib import Path

import entsoe
from entsoe.mappings import Area

OUTLINES = Path(entsoe.__file__).parent / "geo" / "geojson"
# Countries that are part of a larger bidding zone, which their own code doesn't show
LARGER_ZONES = {"IE": ["IE_SEM"], "NIE": ["IE_SEM"], "LU": ["DE_LU"]}

Ring = list[tuple[float, float]]  # points as (longitude, latitude)


def get_bidding_zones(country_code: str) -> list[str]:
    """List the bidding zones to use instead of this country code, which is none if the code is that of a bidding zone itself."""
    if country_code in LARGER_ZONES:
        return LARGER_ZONES[country_code]
    if (OUTLINES / f"{country_code}.geojson").exists():
        return []
    # The outlines include former zones, which are not among the areas.
    return sorted(
        path.stem
        for path in OUTLINES.glob(f"{country_code}_*.geojson")
        if path.stem in Area.__members__
    )


def get_central_location(zone: str) -> tuple[float, float] | None:
    """Return the latitude and longitude of a central point within the zone, or None if its outline is unknown.

    This looks at the zone's largest connected area, so islands and overseas territories don't pull it out to sea.
    """
    path = OUTLINES / f"{zone}.geojson"
    if not path.exists():
        return None
    polygons: list[list[Ring]] = []
    for feature in json.loads(path.read_text())["features"]:
        geometry = feature["geometry"]
        coordinates = geometry["coordinates"]
        polygons += [coordinates] if geometry["type"] == "Polygon" else coordinates
    # The first ring of a polygon is its outline, and any others are holes.
    largest = max(polygons, key=lambda polygon: measure(polygon[0])[0])
    _, longitude, latitude = measure(largest[0])
    # Going around a bend, as Croatia does, the center can lie outside, so take the middle of the widest stretch at its latitude.
    crossings = find_crossings(largest, latitude)
    stretches = list(zip(crossings[::2], crossings[1::2]))
    if not any(west < longitude < east for west, east in stretches):
        west, east = max(stretches, key=lambda stretch: stretch[1] - stretch[0])
        longitude = (west + east) / 2
    return round(latitude, 4), round(longitude, 4)


def measure(ring: Ring) -> tuple[float, float, float]:
    """Return the area (only good for comparing) of what the ring encloses, and the longitude and latitude of its center."""
    x0, y0 = ring[0][:2]
    area = x_moment = y_moment = 0.0
    for (x1, y1, *_), (x2, y2, *_) in zip(ring, ring[1:]):
        # Relative to the first point, for accuracy
        x1, y1, x2, y2 = x1 - x0, y1 - y0, x2 - x0, y2 - y0
        cross = x1 * y2 - x2 * y1
        area += cross / 2
        x_moment += (x1 + x2) * cross / 6
        y_moment += (y1 + y2) * cross / 6
    longitude, latitude = x0 + x_moment / area, y0 + y_moment / area
    # A degree of longitude covers less distance further north.
    return abs(area) * cos(radians(latitude)), longitude, latitude


def find_crossings(polygon: list[Ring], latitude: float) -> list[float]:
    """List the longitudes, from west to east, at which the polygon's edges cross the latitude, going in and out in turn."""
    return sorted(
        x1 + (latitude - y1) * (x2 - x1) / (y2 - y1)
        for ring in polygon
        for (x1, y1, *_), (x2, y2, *_) in zip(ring, ring[1:])
        if (y1 > latitude) != (y2 > latitude)
    )
