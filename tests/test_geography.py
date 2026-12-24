"""Tests for finding bidding zones and where they are."""

import json

import pytest

pytest.importorskip("flexmeasures")

from flexmeasures_entsoe import geography  # noqa: E402
from flexmeasures_entsoe.geography import (  # noqa: E402
    OUTLINES,
    find_crossings,
    get_bidding_zones,
    get_central_location,
)


@pytest.mark.parametrize(
    "code, zones",
    [
        ("DK", ["DK_1", "DK_2"]),
        ("DE", ["DE_LU"]),
        ("LU", ["DE_LU"]),
        ("NL", []),
        ("DE_LU", []),
        ("GB", []),  # unknown, so there is nothing to suggest
    ],
)
def test_bidding_zones(code, zones):
    assert get_bidding_zones(code) == zones


def test_former_bidding_zones_are_not_suggested():
    assert "IT_NORD" in get_bidding_zones("IT")
    assert not [zone for zone in get_bidding_zones("IT") if zone.endswith("2020")]


@pytest.mark.parametrize("zone", sorted(path.stem for path in OUTLINES.glob("*")))
def test_every_location_is_within_its_zone(zone):
    latitude, longitude = get_central_location(zone)

    features = json.loads((OUTLINES / f"{zone}.geojson").read_text())["features"]
    polygons = []
    for geometry in (feature["geometry"] for feature in features):
        is_single = geometry["type"] == "Polygon"
        polygons += [geometry["coordinates"]] if is_single else geometry["coordinates"]
    # A point is inside if there is an odd number of edges to the west of it.
    assert any(
        sum(x < longitude for x in find_crossings(polygon, latitude)) % 2
        for polygon in polygons
    )


def test_no_location_without_an_outline():
    assert get_central_location("GB") is None


def test_the_center_of_a_bent_zone_is_moved_inside(monkeypatch, tmp_path):
    """The center of this U-shape is in its opening, at longitude 5."""
    u_shape = [[0, 0], [10, 0], [10, 9], [7, 9], [7, 1], [2, 1], [2, 9], [0, 9], [0, 0]]
    islet = [[90, 0], [91, 0], [91, 1], [90, 1], [90, 0]]
    geometry = {"type": "MultiPolygon", "coordinates": [[islet], [u_shape]]}
    outline = {"features": [{"geometry": geometry}]}
    (tmp_path / "U.geojson").write_text(json.dumps(outline))
    monkeypatch.setattr(geography, "OUTLINES", tmp_path)

    latitude, longitude = get_central_location("U")

    assert 1 < latitude < 9
    assert longitude == 8.5  # in the wider of the two legs
