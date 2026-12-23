"""
Cofy API - application entrypoint.

This file bootstraps the CofyApi app and registers the modules you need.
See https://github.com/EnergieID/cofy-api for all available modules & options.

Quick start:
  1. Copy .env.example → .env and fill in your values
  2. `uv sync` to install dependencies
  3. `poe dev` to start the dev server (auto-reloads, reads .env)
"""

import json
from os import environ

from cofy.api import CofyAPI, TokenAuth, TokenInfo
from cofy.modules.directive import DirectiveModule, DynamicBoundaryDirectiveSource
from cofy.modules.timeseries import TimeseriesModule

from directive.dbsource import BoundaryDBSource, SignalDBSource
from simultaneity.dbsource import SimultaneityDBSource

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
# TokenAuth protects all module endpoints with simple bearer tokens.
# Each token gets a name, which shows up in logs and API responses.
api_token = environ.get("ENERGY_ID_COFY_API_TOKEN")
if not api_token:
    raise RuntimeError("ENERGY_ID_COFY_API_TOKEN is not set")

cofy = CofyAPI(auth=TokenAuth(tokens=[TokenInfo(name="EnergyID", key=api_token)]))

# ---------------------------------------------------------------------------
# Modules – uncomment / add the ones you need
# ---------------------------------------------------------------------------
# Each module exposes its own set of API routes under the name you choose.
# Browse the available modules:  https://github.com/EnergieID/cofy-api

forecasts = json.loads(environ.get("FORECASTS", "{}"))
for name, id in forecasts.items():
    cofy.register_module(
        DirectiveModule(
            source=DynamicBoundaryDirectiveSource(
                signal_source=SignalDBSource(
                    db_url=environ.get("DB_URL", "postgresql+asyncpg://cofy:cofy@localhost:5432/epv"),
                    itemid=id,
                ),
                boundary_source=BoundaryDBSource(
                    db_url=environ.get(
                        "BOUNDARY_DB_URL", environ.get("DB_URL", "postgresql+asyncpg://cofy:cofy@localhost:5432/epv")
                    ),
                    cohort_id=name,
                ),
            ),
            name=name,
            description=f"Directive for community {name}",
            default_args={
                "resolution": "PT15M",
            },
        )
    )

simultaneity_itemid = environ.get("SIMULTANEITY_ITEMID")
if simultaneity_itemid:
    cofy.register_module(
        TimeseriesModule(
            source=SimultaneityDBSource(
                db_url=environ.get("DB_URL", "postgresql+asyncpg://cofy:cofy@localhost:5432/epv"),
                itemid=int(simultaneity_itemid),
            ),
            name="simultaneity",
            description="Pre-computed simultaneity percentage",
            default_args={
                "resolution": "P7D",
            },
        )
    )
