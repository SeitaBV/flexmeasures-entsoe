# ENTSO-E forecasts & data

Importing data which can be relevant for energy flexibility services via ENTSO-E's API into FlexMeasures.

We start with data about the upcoming day.

- Generation forecasts for the upcoming day
- Based on these, CO2 content for the upcoming day
- Day-ahead prices


## Usage

Importing tomorrow's prices:

    flexmeasures entsoe import-day-ahead-prices

Importing tomorrow's generation (incl. CO2 estimated content):

    flexmeasures entsoe import-day-ahead-generation

Use ``--help`` to learn more usage details.


### Setting up a zone with its automations

On FlexMeasures v1.1.0 or later, one command sets up a transmission zone that keeps itself up to date:

    flexmeasures entsoe add-zone --country BE

This adds a public asset ("BE transmission zone"), located centrally in the zone, with a price sensor, and two active automations:
one imports the day-ahead prices, the other adds the public holidays.
Add `--with-generation` to also import the day-ahead generation forecasts and CO₂ intensity,
and `--with-outages` to also import how much generation capacity is unavailable because of outages.
Each new automation also runs once right away, unless you use `--no-run-now`.

You can run the command again at any time. It only adds what is missing:
an automation of the same type that the zone already has is left as it is, also if it's inactive.
It also sets up the graphs on the asset's graphs page. If you changed those, your graphs stay as they are, and only graphs for newly added automations are put below them.

The automations need `flexmeasures jobs run-automations` to run every minute, and a worker that includes the ingestion queue.
Use the code of the bidding zone where it differs from the country, such as `DE_LU` for German prices, or `IT_NORD` for those in the north of Italy.
For the code of a country with other bidding zones, such as `IT`, the command adds nothing and lists the zones to use.
The location comes from the zone outlines in `entsoe-py`. Where it has none, such as for `GB`, or if the asset already has a location, none is set.

The next sections describe how to create each automation yourself, for instance on another asset.


### Running the price import as an automation

On FlexMeasures v1.1.0 or later, this plugin registers
`entsoe-day-ahead-prices`. The automation uses the `ingestion` queue and writes to an
existing price sensor. The ENTSO-E token remains in the server configuration.

Create a configuration file named `entsoe-price-config.yml`:

```yaml
sensor: 123
country-code: NL
country-timezone: Europe/Amsterdam
```

Optionally, create `entsoe-price-parameters.yml` to choose the range imported by each run:

```yaml
import-range: tomorrow
fail-on-incomplete-data: false
```

Then create a daily automation on the asset that owns sensor 123:

```bash
flexmeasures add automation \
    --asset 45 \
    --name "Import ENTSO-E day-ahead prices" \
    --type entsoe-day-ahead-prices \
    --cron "15 14 * * *" \
    --timezone Europe/Amsterdam \
    --config entsoe-price-config.yml \
    --parameters entsoe-price-parameters.yml
```

The parameter file may be omitted; the default range is `today-and-tomorrow`. A worker
that includes the ingestion queue must be running:

```bash
flexmeasures jobs run-worker --queue ingestion
```

If your FlexMeasures version lets plugin automations retry failed jobs, an import can be tried again until ENTSO-E has published all prices.
Set `fail-on-incomplete-data: true` in the parameter file, so that an import without all prices fails, and add the retry settings, for example:

```bash
    --max-job-retries 4 \
    --job-retry-delay PT2H
```

This tries again about every 2 hours, at most 4 times.
The `import-range` counts from when the import's job was queued, which for a retry is when its first attempt was queued.
So a retry after midnight still imports the day that the first attempt was for, and so does an import that had to wait for a worker until after midnight.
Automations that depend on the import wait until it succeeds or runs out of retries.

The automation records under its own ENTSO-E source. That source belongs to the organisation owning the asset.
On a public asset, it belongs to the ENTSO-E account, as the source of the CLI import does, so filtering by that
account finds both (from FlexMeasures v1.3.0 on; before, it belongs to no organisation).
Automation sources made without an organisation keep none. Set the ENTSO-E account on them when upgrading;
otherwise, giving their automation a new configuration, or creating it again, makes a new source with a new ID.
The generation import below works the same way.

The automation currently imports the day-ahead price series only. The CLI remains the
way to import optional regressors and neighboring-country series.


### Running the generation import as an automation

This plugin also registers `entsoe-day-ahead-generation`, the automation version of
`import-day-ahead-generation`. It also uses the `ingestion` queue. Name the sensors to import into;
each is optional, and the automation only queries ENTSO-E for what the named sensors need.
Create `entsoe-generation-config.yml`:

```yaml
sensors:
  scheduled-generation: 201
  solar: 202
  wind-onshore: 203
  wind-offshore: 204
  co2-intensity: 205
country-code: NL
country-timezone: Europe/Amsterdam
```

The parameters are the same as for the price automation (`import-range`, `fail-on-incomplete-data`).
Then create a daily automation on the asset that owns these sensors:

```bash
flexmeasures add automation \
    --asset 45 \
    --name "Import ENTSO-E day-ahead generation" \
    --type entsoe-day-ahead-generation \
    --cron "30 14 * * *" \
    --timezone Europe/Amsterdam \
    --config entsoe-generation-config.yml
```

The automation records all its series under one source, so the CO₂ intensity is recorded under the ENTSO-E source
(`ENTSOE_DATA_SOURCE_NAME`, `ENTSO-E` by default) rather than the derived-data source
(`ENTSOE_DERIVED_DATA_SOURCE`, `FlexMeasures ENTSO-E` by default), as the CLI does.


### Annotating public holidays as an automation

Public holidays help forecasting, but someone has to add them every year.
The `public-holidays` automation does that: it annotates its asset with the national public holidays of this year and the next.
ENTSO-E doesn't publish holidays, so they are computed by the `workalendar` package, which FlexMeasures already uses.
No token is needed. Create `holidays-config.yml`:

```yaml
country-code: BE
```

Then create a monthly automation on the asset to annotate, such as the transmission zone:

```bash
flexmeasures add automation \
    --asset 45 \
    --name "Add public holidays" \
    --type public-holidays \
    --cron "0 3 1 * *" \
    --timezone Europe/Brussels \
    --config holidays-config.yml
```

- Each run only adds holidays that are missing, also if the others came from `flexmeasures add holidays`. It never changes or removes any.
- Set the parameter `years-ahead` (1 by default) to look further ahead.
- The timezone is that of the country, unless you set `country-timezone` in the configuration.
- Regional holidays are left out. A bidding zone gets the holidays of the country its code starts with, so `DE_LU` gets the German ones.

To use the holidays in a forecast, refer to the asset in the forecaster's `annotation-regressors`.


### Running the outage import as an automation

The `entsoe-outages` automation imports how much generation capacity (MW) is unavailable per hour, from tomorrow until 30 days ahead:
in total, because of planned maintenance, and because of unplanned outages. Create `entsoe-outages-config.yml`, naming at least one of the sensors:

```yaml
sensors:
  total: 206
  planned: 207
  unplanned: 208
country-code: BE
country-timezone: Europe/Brussels
```

Then create an hourly automation on the asset that owns these sensors:

```bash
flexmeasures add automation \
    --asset 45 \
    --name "Import ENTSO-E outages" \
    --type entsoe-outages \
    --cron "35 * * * *" \
    --timezone Europe/Brussels \
    --config entsoe-outages-config.yml
```

- Each run records what changed, with the time of the run as belief time. For example, if an outage is extended or withdrawn, only the hours it affects get new values.
- A unit with several outages at the same time counts once, with the largest of them. If these are of both kinds, it counts in both, so the two can add up to more than the total.
- Planned maintenance is known well ahead, but most unplanned outages are not, so expect the total for later days to go up.
- Set the parameter `days-ahead` (30 by default) to look further ahead.


### Importing extra regressors for price forecasting

Research on the Dutch (NL) day-ahead market established that ENTSO-E day-ahead *fundamentals* dramatically improve day-ahead **price** forecasting, especially for hard cases (public holidays and the solar-driven midday price collapse):

- **Residual load** (= day-ahead load forecast − day-ahead wind & solar forecast) is the single best regressor. Because the day-ahead *price* is formed against these very forecasts, residual load flattens the spurious holiday-morning price peak and captures the midday collapse.
- **Generation outages** (day-ahead-known unavailable capacity) are a weaker, but physically relevant, regressor for scarcity.
- **Neighbouring countries' regressors** matter too: a €500+/MWh NL scarcity spike is usually a *regional* NW-European event (Germany, Belgium, Great Britain and the Nordics tight at the same time, so imports dry up). Neighbours' day-ahead residual-load forecasts measurably improve NL spike and evening-peak forecasts.

While importing day-ahead prices, you can *also* pull these regressor series, each into its own sensor (in MW). Choose what to import with the `--include-*` flags (all default to off):

    flexmeasures entsoe import-day-ahead-prices \
        --include-load-forecast \
        --include-wind-solar-forecast \
        --include-residual-load \
        --include-outages

The flags are independent, so you can import just what you need, e.g. only residual load:

    flexmeasures entsoe import-day-ahead-prices --include-residual-load

Or use `--include-all` as a shorthand for "import everything" (all regressors *and* neighbours):

    flexmeasures entsoe import-day-ahead-prices --include-all

| Flag | Sensor(s) created/used | Unit | Source |
| --- | --- | --- | --- |
| `--include-load-forecast` | `Day-ahead load forecast` | MW | ENTSO-E |
| `--include-wind-solar-forecast` | `Solar`, `Wind Onshore`, `Wind Offshore` (shared with the generation import) | MW | ENTSO-E |
| `--include-residual-load` | `Residual load` | MW | derived (`ENTSOE_DERIVED_DATA_SOURCE`) |
| `--include-outages` | `Generation outages` | MW | ENTSO-E |
| `--include-neighbours` | The selected regressors above (except outages), for each neighbour, on the neighbour's own transmission-zone asset | MW | ENTSO-E / derived |
| `--include-all` | Shorthand: turns on all of the above (every regressor **and** `--include-neighbours`) | MW | ENTSO-E / derived |

Notes:

- `--include-residual-load` implies fetching both the load forecast and the wind & solar forecast (it needs them to derive residual load), but it only *saves* those series if their own flag is also set.
- `--include-all` composes with the individual flags — setting it simply forces everything on.
- Each single-sensor regressor can be pointed at a specific existing sensor with `--load-forecast-sensor`, `--residual-load-sensor` and `--outages-sensor` (by sensor ID). Otherwise a sensibly-named sensor is created/looked up automatically.
- **Generation outages and the day-ahead knowledge horizon.** For each target hour we sum the unavailable capacity (`nominal_power − avail_qty`) of every outage overlapping that hour, but *only* if the outage was **published (`created_doc_time`) before that hour's delivery day** (local midnight). Day-ahead prices are set with only the information known before the delivery day, so counting an outage announced on or after the delivery day would leak look-ahead information into the regressor. A unit with several outages at the same time counts once, with the largest of them. The publication time is checked per target hour, so a multi-day range aggregates correctly without leaking.

#### Importing neighbours' regressors

Add `--include-neighbours` to *also* pull the selected regressors (all except outages, which stay domestic-only) for the price country's interconnected neighbours:

    flexmeasures entsoe import-day-ahead-prices \
        --include-residual-load \
        --include-neighbours

The neighbour set comes straight from ENTSO-E's own maintained mapping (`entsoe.mappings.NEIGHBOURS`), so it covers every country and tracks interconnection changes as the `entsoe-py` library is updated. For NL this yields `BE`, `DE_LU`, `DE_AT_LU`, `GB`, `NO_2` and `DK_1`.

Each neighbour's series are saved to **plainly-named** sensors (`Residual load`, `Day-ahead load forecast`, ...) that live on **that neighbour's own transmission-zone asset** and carry **that country's own timezone** (e.g. `Europe/London` for GB, `Europe/Oslo` for NO_2). So a country's identity comes from the asset, not from a name suffix: NL's `Residual load` and DE_LU's `Residual load` are distinct sensors on distinct assets.

- Neighbour data is fetched **leniently**: if a neighbour publishes no data for a series (e.g. `NO_2` / `DK_1` have little or no wind & solar forecast, or a deprecated zone like `DE_AT_LU` has no day-ahead data), that series is skipped with a warning instead of aborting the import — and residual load simply falls back to the plain load forecast there. No empty sensors are created for series with no data.
- Countries that ENTSO-E lists no neighbours for make `--include-neighbours` a harmless no-op.


### October 1st 2025 go-live for ENTSO-E moving to 15-minute day-ahead prices

ENTSO-E is moving from 1-hour day-ahead prices 15-minute day-ahead prices on October 1st 2025.
To prepare for this transition, you have two choices:

1. resample your existing price sensor in FlexMeasures from 1 hour to 15 minutes, or
2. get a new sensor for the 15-minute data.

If you do this *after* the go-live moment, the `flexmeasures-entsoe` package just keeps resampling the 15-minute ENTSO-E data to hourly data.

#### 1. Resampling

**The upside** of resampling your existing price data is that the sensor ID of your price sensor in FlexMeasures will remain the same.
Depending on your system setup, `Forecaster`/`Reporter`/`Scheduler` configurations (such as an asset's `flex-context`) may depend on it, and your users may expect the 15-minute data to live under the same sensor.

**The downside** is that it quadruples your data for that sensor, due to the fact that FlexMeasures only supports a fixed resolution for any given sensor. Although there should be no noticeable hit in performance, it obviously leads to redundant data in the price history before October 1st 2025.  

**To resample** your historical data, use:

```bash
flexmeasures edit resample-data --sensor <ID of your day-ahead price sensor> --event-resolution 15
```

The `flexmeasures-entsoe` package already automatically resamples the ENTSO-E data to the resolution of your sensor.

If you use a `Reporter` to derive retail prices or to compute energy costs, there is no need to update its configuration; just resample these sensors too, using the previous command (replacing the sensor ID as needed).
Alternatively, if you want to keep these sensors in their original resolution, and find that your reporters fail with an `AssertionError` about mismatched resolutions, you may need to add the `--resolution PT1H` option when using the `flexmeasures add report` command.

#### 2. Getting a new sensor

**The upside** is that this doesn't quadruple your historic data (see *the downside* of resampling, above).

**The downside** is that you may need to revise `Forecaster`/`Reporter`/`Scheduler` configurations (such as an asset's `flex-context`) and notify users (see *the upside* of resampling, above).

**To get a new sensor**, rename your existing *Day-ahead prices* sensor in the FlexMeasures UI.

The `flexmeasures-entsoe` package will then automatically create a new 15-minute price sensor the next time `flexmeasures entsoe import-day-ahead-prices` is run, assigning it a new sensor ID.

If you have any price or costs sensors using a `Reporter` to derive values from the day-ahead wholesale prices, update the sensor ID in the configuration of each `Reporter`.
Finally, either resample each derived sensor using:

```bash
flexmeasures edit resample-data --sensor <ID of your derivative sensor> --event-resolution 15
```

or, if you want to keep these sensors in their original resolution, and find that your reporters fail with an `AssertionError` about mismatched resolutions, you may need to add the `--resolution PT1H` option when using the `flexmeasures add report` command.

## Installation

First of all, this is a FlexMeasures plugin. Consult the FlexMeasures documentation for setup.

1. Add the plugin to [the `FLEXMEASURES_PLUGINS` setting](https://flexmeasures.readthedocs.io/stable/configuration.html#flexmeasures-plugins). Either use `/path/to/flexmeasures-entsoe/flexmeasures_entsoe` or `flexmeasures_entsoe` if you installed this as a package locally (see step 3 below).

2. Add `ENTSOE_AUTH_TOKEN` to your FlexMeasures config (e.g. ~/.flexmeasures.cfg).
You can generate this token after you made an account at ENTSO-E, read more [here](https://transparencyplatform.zendesk.com/hc/en-us/articles/12845911031188-How-to-get-security-token). 

   Optionally, override other settings (defaults shown here):

       ENTSOE_COUNTRY_CODE = "NL"
       ENTSOE_COUNTRY_TIMEZONE = "Europe/Amsterdam"
       ENTSOE_DERIVED_DATA_SOURCE = "FlexMeasures ENTSO-E"

   The `ENTSOE_DERIVED_DATA_SOURCE` option is used to name the source of data that this plugin derives from ENTSO-E data, like a CO₂ signal.
   Original ENTSO-E data is reported as being sourced by `"ENTSO-E"`.

3. To install this plugin locally as a package, activate your FlexMeasures environment and run `uv pip install .` (or `pip install .`).

   For activating the environment, there are two options:

   ```
   source /path/to/flexmeasures/.venv/bin/activate
   uv pip install .
   ```

   ```
   cd /path/to/flexmeasures
   uv pip install /path/to/flexmeasures-entsoe
   ```

   Note:
   - Use `-e` while developing the plugin, so code changes apply on app restart.
   - `uv sync` in FlexMeasures (also run by its `make install*` targets) removes the plugin again. Reinstall it afterwards, or use `uv sync --inexact`.


## Testing

ENTSO-E provides a test server (iop) for development. It's good practice not to overwhelm their production server.

Set ``ENTSOE_USE_TEST_SERVER=True`` to enable this.

In that case, this plugin will look for the auth token in the config setting ``ENTSOE_AUTH_TOKEN_TEST_SERVER``.

Note, however, that ENTSO-E usually does not seem to make the latest data available there. Asking for the next day can often get an empty response.


## Supported FlexMeasures versions

This plugin targets these FlexMeasures capability tiers:

| FlexMeasures version | Behavior |
|---|---|
| `< 0.32` | Uses the legacy `get_data_source` factory; no account is linked to the ENTSO-E source. |
| `>= 0.32` | Uses the account-linked source API (`get_or_create_source` with an `Account`). |
| `>= 1.3` | Also links the sources of automations on public assets to the ENTSO-E account. |

This package supports Python 3.10 through 3.12, following the Python support policy of the currently supported FlexMeasures releases.

The oldest supported FlexMeasures release line is `0.31.*`.
CI is run against `0.31.*` (minimum supported legacy release), `0.32.*` (first account-linked release), `1.0.*`, `1.2.*` (first release to support pandas 3), and the latest released FlexMeasures version across all supported Python versions.
FlexMeasures `1.2.*` needs Python 3.11 or newer, so it is not tested on Python 3.10.
The plugin works with both pandas 2 and pandas 3; pandas 3 needs Python 3.11 or newer, so the Python 3.10 jobs keep testing pandas 2.
When a new FlexMeasures release introduces breaking changes the matrix should be updated accordingly.


## Development

We use [uv](https://docs.astral.sh/uv/) to manage the development environment.
Set it up (this installs FlexMeasures and all dev tooling into `.venv`, plus our git hooks):

    uv sync
    uv run poe install-hooks

To keep our code quality high, we use pre-commit. Try it:

    uv run pre-commit run --all-files --show-diff-on-failure

Other tasks (see `[tool.poe.tasks]` in `pyproject.toml`):

    uv run pytest          # run the test suite
    uv run poe lint        # flake8
    uv run poe format      # black
    uv run poe mypy        # static typing


### Versioning

This plugin derives its version from git tags (via hatch-vcs). Tags use a `v` prefix, which hatch-vcs strips: tag `v1.0.0` gives version `1.0.0`.

To release a new version:

- `git tag -s -a vX.Y.Z` (don't forget the `v`)
- `git push --tags`
- add a release on GitHub based on the tag
- close the milestone (if it exists) and open the next


### Migration from make/pip to uv

This project has moved from `setup.py` + `Makefile` to uv. If you're an existing contributor:

| Old | New |
|-----|-----|
| `make install` | `uv pip install -e .` |
| `make install-for-dev` | `uv sync && uv run poe install-hooks` |
| `make test` | `uv run pytest` or `uv run poe test` |
| `./run_mypy.sh` | `uv run poe mypy` |

If you had the old hooks installed, reinstall them: `uv run poe install-hooks`
