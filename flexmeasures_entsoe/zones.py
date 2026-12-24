"""Setting up a transmission zone: its asset, its sensors and the automations that keep it up to date.

FlexMeasures imports every module of a plugin, also in releases without plugin automations (before v1.1.0),
so what only later releases have is imported where it is used.
"""

from __future__ import annotations

import importlib.util
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

import click
from entsoe.mappings import lookup_area
from flask.cli import with_appcontext
from flexmeasures import Asset, Sensor
from flexmeasures.cli.utils import MsgStyle
from flexmeasures.data import db
from redis.exceptions import RedisError
from sqlalchemy import select

from . import entsoe_data_bp
from .annotations.holidays import get_calendar_class
from .generation import generation_sensors
from .geography import get_bidding_zones, get_central_location
from .outages import outage_sensors
from .prices import pricing_sensors
from .prices.regressors import timezone_for
from .utils import (
    ensure_country_code_and_timezone,
    ensure_sensors,
    ensure_transmission_zone_asset,
)

if TYPE_CHECKING:
    from flexmeasures.data.models.automations import Automation

GENERATION_OUTPUTS = {
    "scheduled-generation": "Scheduled generation",
    "solar": "Solar",
    "wind-onshore": "Wind Onshore",
    "wind-offshore": "Wind Offshore",
    "co2-intensity": "CO₂ intensity",
}

OUTAGE_OUTPUTS = {
    "total": "Generation outages",
    "planned": "Planned generation outages",
    "unplanned": "Unplanned generation outages",
}


@dataclass(frozen=True)
class ZoneAutomation:
    """An automation that a transmission zone is set up with."""

    type_id: str
    name: str
    cronstr: str
    # The sensors it writes to, by the specifications that `ensure_sensors` takes
    sensor_specifications: tuple = ()
    # Turns those sensors, by name, into the configuration that is specific to this type
    configure: Callable[[dict[str, Sensor]], dict] = lambda sensors: {}


# Prices for the next day are published around 13:00, and later on days with delays, so look for them more than once.
PRICES = ZoneAutomation(
    type_id="entsoe-day-ahead-prices",
    name="Import ENTSO-E day-ahead prices",
    cronstr="5 13,14,16,19 * * *",
    sensor_specifications=pricing_sensors,
    configure=lambda sensors: {"sensor": sensors["Day-ahead prices"].id},
)
GENERATION = ZoneAutomation(
    type_id="entsoe-day-ahead-generation",
    name="Import ENTSO-E day-ahead generation",
    cronstr="25 14,18 * * *",
    sensor_specifications=generation_sensors,
    configure=lambda sensors: {
        "sensors": {
            output: sensors[name].id for output, name in GENERATION_OUTPUTS.items()
        }
    },
)
HOLIDAYS = ZoneAutomation(
    type_id="public-holidays",
    name="Add public holidays",
    cronstr="0 3 1 * *",
)

OUTAGES = ZoneAutomation(
    type_id="entsoe-outages",
    name="Import ENTSO-E outages",
    cronstr="35 * * * *",
    sensor_specifications=outage_sensors,
    configure=lambda sensors: {
        "sensors": {output: sensors[name].id for output, name in OUTAGE_OUTPUTS.items()}
    },
)


def set_up_automation(
    zone: Asset, spec: ZoneAutomation, country_code: str, timezone: str
) -> Automation | None:
    """Create the automation with its sensors, unless the zone already has an automation of the same type.

    An existing one is left as it is, also if it has other settings or is inactive.

    :returns: the new automation, not yet committed, or None if there already was one.
    """
    from flexmeasures.data.models.automations import Automation
    from flexmeasures.data.services.automations import create_automation

    existing = db.session.scalars(
        select(Automation)
        .filter_by(asset_id=zone.id, type=spec.type_id)
        .order_by(Automation.id)
    ).first()
    if existing is not None:
        state = "" if existing.active else ", which is inactive"
        click.secho(
            f"Kept automation {existing.id} ('{existing.name}'){state}.",
            **MsgStyle.WARN,
        )
        return None
    sensors = ensure_sensors(spec.sensor_specifications, country_code, timezone)
    automation, warnings = create_automation(
        asset=zone,
        name=spec.name,
        cronstr=spec.cronstr,
        timezone=timezone,
        automation_type=spec.type_id,
        config={
            "country-code": country_code,
            "country-timezone": timezone,
            **spec.configure(sensors),
        },
        origin="CLI",
    )
    for warning in warnings:
        click.secho(warning, **MsgStyle.WARN)
    return automation


@entsoe_data_bp.cli.command("add-zone")
@click.option(
    "--country",
    "country_code",
    required=False,
    help="ENTSO-E bidding zone code (such as BE, DE_LU, FR or NL). Defaults to the ENTSOE_COUNTRY_CODE setting.",
)
@click.option(
    "--timezone",
    "country_timezone",
    required=False,
    help="Timezone for the country (such as 'Europe/Amsterdam'). Defaults to the timezone of the given country.",
)
@click.option(
    "--with-generation/--without-generation",
    default=False,
    help="Also import the day-ahead generation forecasts and the CO₂ intensity estimated from them.",
)
@click.option(
    "--with-outages/--without-outages",
    default=False,
    help="Also import how much generation capacity is unavailable because of planned maintenance and unplanned outages.",
)
@click.option(
    "--run-now/--no-run-now",
    default=True,
    help="Also run each new automation once now, rather than only when it is first due.",
)
@with_appcontext
@click.pass_context
def add_zone(
    ctx: click.Context,
    country_code: str | None = None,
    country_timezone: str | None = None,
    with_generation: bool = False,
    with_outages: bool = False,
    run_now: bool = True,
):
    """
    Set up a transmission zone, including the automations that keep it up to date.

    This adds a public asset, located centrally in the zone, with the zone's sensors,
    and active automations that import its day-ahead prices and annotate it with its public holidays.

    Running this again only adds what is missing. For example, use --with-generation later on to also import generation.
    """
    if importlib.util.find_spec("flexmeasures.data.automations") is None:
        raise click.UsageError("This command needs FlexMeasures v1.1.0 or later.")
    if country_code is not None and country_timezone is None:
        country_timezone = timezone_for(country_code)
    country_code, country_timezone = ensure_country_code_and_timezone(
        country_code, country_timezone
    )
    try:
        lookup_area(country_code)
    except (KeyError, ValueError):
        raise click.UsageError(f"ENTSO-E has no country or zone '{country_code}'.")

    bidding_zones = get_bidding_zones(country_code)
    if bidding_zones:
        raise click.UsageError(
            f"{country_code} is not a bidding zone. Use {' or '.join(bidding_zones)} instead."
        )

    specs = [PRICES]
    if with_generation:
        specs.append(GENERATION)
    if with_outages:
        specs.append(OUTAGES)
    if get_calendar_class(country_code) is not None:
        specs.append(HOLIDAYS)
    else:
        click.secho(
            f"There is no holiday calendar for {country_code}, so its holidays are left out.",
            **MsgStyle.WARN,
        )

    zone = ensure_transmission_zone_asset(country_code)
    location = get_central_location(country_code)
    if location and zone.latitude is None and zone.longitude is None:
        zone.latitude, zone.longitude = location
    created = [
        automation
        for spec in specs
        if (automation := set_up_automation(zone, spec, country_code, country_timezone))
    ]
    db.session.commit()
    for automation in created:
        click.secho(
            f"Added automation {automation.id} ('{automation.name}'), which runs at '{automation.cronstr}' ({automation.timezone}).",
            **MsgStyle.SUCCESS,
        )
    if run_now:
        for automation in created:
            run_automation_once(ctx, automation)
    click.secho(
        f"Asset {zone.id} ('{zone.name}') is set up."
        " Its automations need `flexmeasures jobs run-automations` to run every minute, and a worker on the ingestion queue.",
        **MsgStyle.SUCCESS,
    )


def run_automation_once(ctx: click.Context, automation: Automation):
    """Queue a first run, reporting a failure without stopping, as the automation still runs when it is due."""
    from flexmeasures.cli.jobs import fm_jobs

    automation_id = automation.id
    try:
        ctx.invoke(fm_jobs.commands["run-automation"], automation=automation)
    except (click.Abort, RedisError) as exc:
        reason = f" ({exc})" if str(exc) else ""
        click.secho(
            f"Automation {automation_id} could not run now{reason}."
            f" Try again with `flexmeasures jobs run-automation --automation {automation_id}`.",
            **MsgStyle.WARN,
        )
