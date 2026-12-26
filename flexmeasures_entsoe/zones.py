"""Setting up a transmission zone: its asset, its sensors and the automations that keep it up to date.

FlexMeasures imports every module of a plugin, also in releases without plugin automations (before v1.1.0),
so what only later releases have is imported where it is used.
"""

from __future__ import annotations

import importlib.util
from copy import deepcopy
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
    # The graphs of those sensors: the title of each, and the names of the sensors in it
    graphs: tuple[tuple[str, tuple[str, ...]], ...] = ()


# Prices for the next day are published around 13:00, and later on days with delays, so look for them more than once.
PRICES = ZoneAutomation(
    type_id="entsoe-day-ahead-prices",
    name="Import ENTSO-E day-ahead prices",
    cronstr="5 13,14,16,19 * * *",
    sensor_specifications=pricing_sensors,
    configure=lambda sensors: {"sensor": sensors["Day-ahead prices"].id},
    graphs=(("Day-ahead prices", ("Day-ahead prices",)),),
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
    graphs=(
        (
            "Day-ahead generation forecasts",
            ("Scheduled generation", "Solar", "Wind Onshore", "Wind Offshore"),
        ),
        ("CO₂ intensity", ("CO₂ intensity",)),
    ),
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
    graphs=(("Unavailable generation capacity", tuple(OUTAGE_OUTPUTS.values())),),
)

# In the order in which their graphs are shown
AUTOMATIONS: tuple[ZoneAutomation, ...] = (PRICES, GENERATION, OUTAGES, HOLIDAYS)


def set_up_graphs(zone: Asset, created: list[ZoneAutomation]):
    """Show the zone's sensors in graphs, without changing graphs that somebody chose.

    A zone without chosen graphs gets a graph for everything it has sensors for.
    Otherwise, only graphs for what was just created are added, so a graph that somebody removed doesn't come back.
    """
    from flexmeasures.data.schemas.generic_assets import SensorsToShowSchema

    # An empty list means that somebody chose to have no graphs, except in releases that cannot store that none were chosen (before v1.2.0).
    not_chosen: list | None = None if Asset.__table__.c.sensors_to_show.nullable else []
    specs: tuple[ZoneAutomation, ...] = AUTOMATIONS
    graphs: list = []
    shown: set[int] = set()
    if zone.sensors_to_show == not_chosen:
        pass
    elif zone.sensors_to_show:
        specs = tuple(created)
        graphs = deepcopy(list(zone.sensors_to_show))
        shown = set(
            SensorsToShowSchema.flatten(
                SensorsToShowSchema().deserialize(deepcopy(graphs))
            )
        )
    else:
        return
    sensor_ids = {sensor.name: sensor.id for sensor in zone.sensors}
    new_graphs = []
    for spec in specs:
        for title, names in spec.graphs:
            ids = [sensor_ids[name] for name in names if name in sensor_ids]
            if ids and not shown.intersection(ids):
                new_graphs.append({"title": title, "plots": [{"sensors": ids}]})
    if new_graphs:
        zone.sensors_to_show = graphs + new_graphs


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


def check_bidding_zone(country_code: str):
    """Refuse a code that ENTSO-E doesn't know, or that has no prices because the country has other bidding zones."""
    try:
        lookup_area(country_code)
    except (KeyError, ValueError):
        raise click.UsageError(f"ENTSO-E has no country or zone '{country_code}'.")

    bidding_zones = get_bidding_zones(country_code)
    if bidding_zones:
        raise click.UsageError(
            f"{country_code} is not a bidding zone. Use {' or '.join(bidding_zones)} instead."
        )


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

    This adds a public asset, located centrally in the zone, with the zone's sensors and graphs of them,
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
    check_bidding_zone(country_code)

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
    created = []
    created_specs = []
    for spec in specs:
        automation = set_up_automation(zone, spec, country_code, country_timezone)
        if automation is not None:
            created.append(automation)
            created_specs.append(spec)
    set_up_graphs(zone, created_specs)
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
