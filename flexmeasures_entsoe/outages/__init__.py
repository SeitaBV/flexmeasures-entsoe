from datetime import timedelta

from ..prices.regressors import OUTAGES_SENSOR_SPEC

# sensor_name, unit, event_resolution, data sourced directly by ENTSO-E or not (i.e. derived)
outage_sensors = (
    OUTAGES_SENSOR_SPEC,  # the total, which importing prices with --include-outages also records
    ("Planned generation outages", "MW", timedelta(hours=1), True),
    ("Unplanned generation outages", "MW", timedelta(hours=1), True),
)
