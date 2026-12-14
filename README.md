# Pest and Disease Management

:eu: *"This service was created in the context of OpenAgri project (https://horizon-openagri.eu/). OpenAgri has received funding from the EU’s Horizon Europe research and innovation programme under Grant Agreement no. 101134083."*
# Description

The Pest and Disease Management(P&DM) service supports farmers by providing multiple ways of calculating a risk associated with
diseases, Growing Degree Days for pests and other mechanisms.

The service now includes a **fuzzy risk engine** (Mamdani fuzzy inference) that replaces the previous rule-engine approach. Crops and their associated threat models (pests/diseases) are managed via dedicated APIs, and risk scores (0–100) with classifications (Low / Moderate / High / Critical) are returned in the OpenAGRI JSON-LD format.

# Requirements

<ul>
    <li>git</li>
    <li>docker</li>
    <li>docker-compose</li>
</ul>

Docker version used during development: 27.0.3

# Installation

There are two ways to install this service, via docker or directly from source.

<h3> Deploying from source </h3>

When deploying from source, use python 3.11.\
Also, you should use a [venv](https://peps.python.org/pep-0405/) when doing this.

A list of libraries that are required for this service is present in the "requirements.txt" file.\
This service uses FastAPI as a web framework to serve APIs, alembic for database migrations sqlalchemy for database ORM mapping.

You also need a PostgreSQL database (Docker Compose uses `postgres:16.3`). The service reads its settings from environment variables only; it does not load `.env` itself (see Configuration below). With the settings set, run `./entrypoint.sh 8003` from the repository root: it writes the database settings into `alembic.ini` (the file is changed in place), applies the migrations with `alembic upgrade head` and starts the app with `uvicorn --host 0.0.0.0 --port 8003 --app-dir=app main:app`.

To run the tests, install `requirements-test.txt` and run `pytest` from the repository root. `pytest.ini` supplies dummy settings and the tests mock the database, so no PostgreSQL is needed. `ruff check .` checks the code with the rules in `ruff.toml`; GitHub runs both on every push and pull request (`.github/workflows/tests.yml`).

<h3> Deploying via docker </h3>

Copy `.env.example` to `.env` and fill in the values (see Configuration below); Docker Compose reads it for both the database and the service.
After installing <code> docker </code> you can run the following commands to run the application:

```
docker compose build
docker compose up
```

Instead of building, `docker compose pull` fetches the published image `ghcr.io/${DOCKER_REGISTRY}/openagri-pestanddiseasemanagement:${TAG}` (with the `.env.example` values: `ghcr.io/openagri-eu/openagri-pestanddiseasemanagement:latest`).

The application will be served on http://127.0.0.1:{SERVICE_PORT}, where SERVICE_PORT is the value read from the .env (8003 in `.env.example`). The APIs are under `/api/v1/`, and interactive API docs are served at `/docs`.

<h3> Configuration </h3>

| Setting | Default | Meaning |
|---------|---------|---------|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB` | required | Database connection. With Docker Compose they also set up the `db` container, whose hostname is `POSTGRES_HOST` |
| `SQLALCHEMY_DATABASE_URI` | built from the five above | The whole database address in one setting, e.g. `postgresql+psycopg2://user:password@db:5432/pdm`; the service then uses it in their place. `entrypoint.sh` still needs the five: it checks them and writes them into `alembic.ini` for the migrations |
| `JWT_KEY`, `JWT_ALGORITHM` | required | Key and algorithm (e.g. `HS256`) for the service's own tokens |
| `ACCESS_TOKEN_EXPIRATION_TIME`, `REFRESH_TOKEN_EXPIRATION_TIME` | `240`, `43200` | Token lifetimes in minutes (4 hours, 30 days) |
| `SERVICE_PORT` | `8003` | Port the service listens on |
| `LOGGING` | `INFO` | Log level, such as `INFO` or `DEBUG` |
| `USING_GATEKEEPER` | `True` | `True`: tokens are checked with the OpenAgri Gatekeeper and the service registers its APIs there at startup; endpoints that take a Farm Calendar parcel ID (such as `/fuzzy-risk/fc/…`) only work with it. `False`: the service's own users and tokens |
| `GATEKEEPER_BASE_URL`, `GATEKEEPER_USERNAME`, `GATEKEEPER_PASSWORD` | `http://gatekeeper:8001/`, none, none | Gatekeeper address and the account used to register the APIs |
| `SERVICE_NAME` | `pdm` | Name the APIs are registered under; the Gatekeeper reaches the service at `http://{SERVICE_NAME}:{SERVICE_PORT}/` |
| `CORS_ORIGINS` | `["*"]` | JSON list of the origins allowed to call the API from a browser |
| `DISABLE_AUTH` | `False` | `True` switches off all authentication; not for production |
| `OFFLINE_DEPLOYMENT`, `WEATHER_SERVICE_BASE_URL` | `False`, none | `True` enables the offline risk-index endpoint (`/model/{ids}/risk-index/forecast/weather-service/offline/`), which reads weather from the Weather service at that URL without a Gatekeeper |
| `ENABLE_WEATHER_ENRICHMENT_ON_PARCEL_CREATE` | `True` | Fetch the past year's weather from OpenMeteo when a parcel is created |
| `GDD_RESET_MONTH` | `1` | Month in which the fuzzy risk engine's degree-day season starts (1 = January) |
| `OPEN_METEO_MIN_FORECAST_DAYS`, `OPEN_METEO_MAX_FORECAST_DAYS` | `1`, `16` | Allowed forecast window |
| `OPEN_METEO_MIN_PAST_DAYS`, `OPEN_METEO_MAX_PAST_DAYS` | `1`, `92` | Allowed past days for the risk-index forecast endpoints |
| `TAG`, `DOCKER_REGISTRY`, `SOURCE_REPO` | — | Docker Compose only: image tag, registry owner and the source repository label |

# Documentation
You can find working examples for GDD and Risk Index calculation in the following pages:

- [GDD](scripts/gdd.md)
- [Risk Index](scripts/riskindex.md)

A list of APIs can be viewed in the [API.md](API.md) file; a running service shows the current, complete list at `/docs` (Swagger UI; the specification is at `/api/v1/openapi.json`).

The basic flow for this service is as follows:
1. The user registers and/or logs in;
2. The user creates their parcel/s (historical weather data is seeded automatically on creation when `ENABLE_WEATHER_ENRICHMENT_ON_PARCEL_CREATE` is `True`, the default)
3. The user creates one or more pest and/or disease models
4. The user queries the system for either risk index or growing degree days (GDD) for pest and disease models respectively

**Fuzzy risk flow (new):**
1. Crops and threat models (with fuzzy rules and biological parameters) are pre-seeded from the reference dataset on first migration
2. The user creates a parcel — one year of historical weather data is fetched automatically from OpenMeteo (unless `ENABLE_WEATHER_ENRICHMENT_ON_PARCEL_CREATE` is `False`)
3. The user calls `/api/v1/fuzzy-risk/calculate/` with a parcel ID and date range for historical risk, or `/api/v1/fuzzy-risk/forecast/` for a forward-looking risk over the coming days. With a Gatekeeper, `/api/v1/fuzzy-risk/fc/forecast/` and `/api/v1/fuzzy-risk/fc/historical/` do the same for a Farm Calendar parcel
4. Responses follow the OpenAGRI JSON-LD format with a 0–100 risk score and a risk class per pest per day

New API prefixes:

| Prefix | Purpose |
|--------|---------|
| `/api/v1/crop/` | Manage crop records |
| `/api/v1/threat-model/` | Manage per-pest fuzzy rule sets; bulk import from Excel or JSON |
| `/api/v1/fuzzy-risk/` | Calculate historical or forecast pest/disease risk |

---

# Fuzzy Risk Engine

## How It Works

The engine is a **Mamdani fuzzy inference system** implemented in `app/utils/fuzzy_risk.py`. For each (pest/disease, day) pair it produces a continuous **risk score 0–100** and a discrete **risk class**.

### 1. Feature Engineering (`compute_features`)

Raw daily weather (columns: `date`, `temp_max`, `temp_min`, `humidity`, `rainfall`) is enriched before any rules fire:

| Derived feature | Description |
|----------------|-------------|
| `temp_avg` | `(temp_max + temp_min) / 2` |
| `temp_avg_Xd`, `humidity_Xd`, `rainfall_Xd` | Rolling means/sums over 3, 7, 14 days |
| `wetness_h` | Estimated leaf-wetness hours per day (from RH + rainfall thresholds) |
| `wetness_3d` | 3-day cumulative leaf-wetness hours |
| `vpd`, `vpd_3d`, `vpd_7d` | Vapour pressure deficit and rolling averages |
| `streak_humXX` | Consecutive days with humidity ≥ XX% (thresholds: 60, 70, 80, 85, 90, 95) |
| `gdd_daily_Xb`, `gdd_cum_Xb` | Daily (`max(0, temp_avg − X)`) and cumulative Growing Degree Days at base temperatures 0, 5, 10°C (plus any pest-specific base); the cumulative sum restarts at each season start (`GDD_RESET_MONTH`, default 1 January) |
| `gdd_cum_pheno` | Phenological GDD (base 5°C); the seasonal gate uses `gdd_cum_Xb` at the pest's `t_base` (default 5°C) |
| `gdd_annual_ref_Xb` | Annual GDD reference (mean of complete seasons, or extrapolated) |

### 2. Biological Gating

Before fuzzy rules are evaluated, two hard gates are checked:

**Lethal temperature gate** — if `temp_avg` is outside `[t_lethal_min, t_lethal_max]`, score is forced to 0 regardless of rules.

**Phenological gate** — if the pest has `pheno_frac_lo`/`pheno_frac_hi` (fraction of annual GDD) or absolute `pheno_lo`/`pheno_hi` (GDD units), a trapezoidal membership function (`mu_pheno`) is computed. When `mu_pheno = 0` the pest is out of season and score is 0 (risk class `Out of season`).

Degree days are summed over the weather the endpoint works with, restarting at each season start. `calculate/`, `forecast/`, `historical/` and `forecast-fetch/` count from the first day of their own weather; `fc/forecast/` and `fc/historical/` also fetch observed weather from the start of the previous season, so the count runs from the season start (1 January by default) and the previous season's total is the annual reference.

### 3. Membership Functions

Three trapezoidal membership functions fuzzify each weather input:

- **`membership_temp(t, lo, hi)`** — gradual ramp over a window proportional to the range width (min transition ±1.5°C)
- **`membership_humidity(h, lo, hi)`** — same approach; if `lo=0, hi=100` returns 1.0 (any humidity matches)
- **`membership_rainfall(r_3d, rain_min)`** — trapezoid on 3-day cumulative rainfall: rises from 0.4 × `rain_min` to 1.0 at `rain_min`, stays 1.0 up to 3 × `rain_min` and falls to 0 at 6 × `rain_min`; if `rain_min=0` returns 1.0

Fungi/bacteria (genus matched against a pathogen keyword list) use **7-day moving averages** for temperature and humidity rather than the daily value, making them smoother and less reactive to single-day spikes.

### 4. Mamdani Inference

For each fuzzy rule in the threat model:

```
mu = min(mu_temp, mu_humidity, mu_rainfall)   # AND aggregation
```

Rules with `mu > FUZZY_MIN_MU` (0.01) are considered active. The defuzzified score is a **weighted mean** of the rule risk scores:

```
score = Σ(mu_i × risk_score_i) / Σ(mu_i)
```

Risk scores per label: `low=10`, `moderate=40`, `high=80`, `critical=100`.

### 5. Post-processing Modifiers

**Humidity streak penalty** — if consecutive wet days < `bio_params.min_streak`, the score is scaled down proportionally.

**Leaf-wetness gate (Mills-type)** — if `bio_params.min_wetness_hours_critical` or `min_wetness_hours_high` are set and the daily wetness hours are below threshold, the score is capped below the corresponding risk class boundary.

**Phenological scaling** — final score is multiplied by `mu_pheno` (0–1), tapering risk at the edges of the active season.

### 6. Risk Classification

| Score range | Class |
|-------------|-------|
| ≥ 88 | Critical |
| ≥ 65 | High |
| ≥ 30 | Moderate |
| < 30 | Low |

---

## ThreatModel Data Structure

Each threat model stored in the `threat_model` table has a `definition` JSONB field with two top-level keys:

```json
{
  "bio_params": {
    "t_base": 5.0,
    "t_lethal_min": -5.0,
    "t_lethal_max": 40.0,
    "min_streak": 3,
    "min_wetness_hours_critical": 10.0,
    "min_wetness_hours_high": 6.0,
    "pheno_frac_lo": 0.1,
    "pheno_frac_hi": 0.9
  },
  "fuzzy_rules": [
    {
      "hum_lo": 70,
      "hum_hi": 100,
      "temp_lo": 10,
      "temp_hi": 25,
      "rain_min": 2.0,
      "risk_level": "high"
    },
    {
      "hum_lo": 60,
      "hum_hi": 100,
      "temp_lo": 5,
      "temp_hi": 30,
      "rain_min": 0.0,
      "risk_level": "moderate"
    }
  ]
}
```

**`bio_params` fields:**

| Field | Type | Description |
|-------|------|-------------|
| `t_base` | float | GDD base temperature (default 5.0°C) |
| `t_lethal_min` | float | Temperature below which organism cannot survive |
| `t_lethal_max` | float | Temperature above which organism cannot survive |
| `t_optimal_min` / `t_optimal_max` | float | Optimal temperature range (checked for order; not used in the score) |
| `min_streak` | int | Minimum consecutive favourable days before full score |
| `min_wetness_hours_critical` | float | Leaf-wetness hours required for Critical class |
| `min_wetness_hours_high` | float | Leaf-wetness hours required for High class |
| `pheno_frac_lo` / `pheno_frac_hi` | float | Season window as fraction of annual GDD (0–1) |
| `pheno_lo` / `pheno_hi` | float | Season window as absolute GDD units (alternative to fractions) |

When a threat model is created or updated, `min_streak` (a whole number), the hours, fractions and GDD values can't be negative, and the ranges must run from low to high: `t_lethal_min` ≤ `t_optimal_min` ≤ `t_optimal_max` ≤ `t_lethal_max`, `pheno_frac_lo` ≤ `pheno_frac_hi`, `pheno_lo` ≤ `pheno_hi` (each pair checked when both are given). Temperatures may be any number. `scientific_name` and `common_name` are trimmed and must be 1 to 50 characters; on update they, `definition` and `crop_id` can be left out but not set to null, and a new `crop_id` must name an existing crop.

**`fuzzy_rules` fields:**

| Field | Type | Description |
|-------|------|-------------|
| `hum_lo` / `hum_hi` | float | Humidity range (%) that activates the rule |
| `temp_lo` / `temp_hi` | float | Temperature range (°C) that activates the rule |
| `rain_min` | float | Minimum 3-day cumulative rainfall (mm) required; 0 = no requirement |
| `risk_level` | enum | `low` / `moderate` / `high` / `critical` |

A definition needs at least one rule. `hum_lo` and `hum_hi` must lie between 0 and 100, `rain_min` can't be negative, and each range must run from low to high. A rule field left out means any humidity (0–100), any temperature or no rainfall requirement.

---

## API Reference

All endpoints require a valid JWT (`Authorization: Bearer <token>`).

### Crop endpoints — `/api/v1/crop/`

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/v1/crop/` | List all crops |
| `POST` | `/api/v1/crop/` | Create a crop |
| `DELETE` | `/api/v1/crop/{id}/` | Delete a crop (cascades to threat models) |

### Threat Model endpoints — `/api/v1/threat-model/`

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/v1/threat-model/` | List all threat models (optional `?crop_id=` filter) |
| `POST` | `/api/v1/threat-model/` | Create a threat model |
| `PATCH` | `/api/v1/threat-model/{id}/` | Update the fields sent (a `definition` sent replaces the stored one) |
| `DELETE` | `/api/v1/threat-model/{id}/` | Delete a threat model |
| `POST` | `/api/v1/threat-model/import-excel/` | Bulk import crops and threat models from `.xlsx` (columns as in `data/db_crops_PDM.xlsx`). Every row is checked first; if any row has a problem nothing is saved and the 422 answer lists row, column and message. Existing threat models (same scientific name and crop) are skipped |
| `POST` | `/api/v1/threat-model/import-json/` | Merge `bio_params` from a `.json` file (format of `data/pest.json`, supports JSONC comments) into existing threat models, matched by label or scientific name |

### Fuzzy Risk endpoints — `/api/v1/fuzzy-risk/`

#### `POST /api/v1/fuzzy-risk/calculate/`

Calculates risk from **weather data already stored in the database** for a parcel.

```json
{
  "parcel_id": 1,
  "from_date": "2024-06-01",
  "to_date": "2024-06-30",
  "threat_model_ids": ["uuid-1", "uuid-2"]
}
```

- `threat_model_ids` is optional — omit to run all threat models.
- Returns 404 if no weather rows exist for the parcel and date range.
- Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

#### `POST /api/v1/fuzzy-risk/forecast/`

Calculates risk from a **live OpenMeteo forecast** for a parcel's location.

```json
{
  "parcel_id": 1,
  "days_ahead": 7,
  "threat_model_ids": null
}
```

- `days_ahead` defaults to 7; clamped to the configured min/max forecast window (1–16 days by default).
- Weather data is fetched live and not stored.
- Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

#### `POST /api/v1/fuzzy-risk/historical/`

Fetches historical weather from the **OpenMeteo archive API**, stores new rows (deduped), then calculates risk.

```json
{
  "parcel_id": 1,
  "from_date": "2024-01-01",
  "to_date": "2024-12-31",
  "threat_model_ids": null
}
```

- Useful for backfilling parcels that have no stored weather data.
- Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

#### `POST /api/v1/fuzzy-risk/forecast-fetch/`

Fetches weather from the **OpenMeteo forecast API** for a specific date range, stores new rows (deduped), then calculates risk.

```json
{
  "parcel_id": 1,
  "from_date": "2025-04-28",
  "to_date": "2025-05-05",
  "threat_model_ids": null
}
```

Same semantics as `historical/` but uses the forecast API.
Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

#### `POST /api/v1/fuzzy-risk/fc/forecast/`

Like `forecast/`, for a **Farm Calendar parcel**: `parcel_id` is the parcel's UUID. Needs `USING_GATEKEEPER=True` (400 otherwise).

```json
{
  "parcel_id": "farm-calendar-parcel-uuid",
  "days_ahead": 7,
  "threat_model_ids": null
}
```

- For the phenological gate, observed weather from the start of the previous season up to the day before the first forecast day is added, so degree days count from the season start; only the forecast days are returned.
- Nothing is stored.
- Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

#### `POST /api/v1/fuzzy-risk/fc/historical/`

Risk for a **past period** of a Farm Calendar parcel, from observed weather (OpenMeteo archive; recent days the archive may not hold yet come from the forecast API). Needs `USING_GATEKEEPER=True`.

```json
{
  "parcel_id": "farm-calendar-parcel-uuid",
  "from_date": "2026-09-01",
  "to_date": "2026-11-30",
  "threat_model_ids": null
}
```

- `to_date` must be yesterday at the latest, `from_date` on or before it, and the period at most 92 days, both ends included (400 otherwise).
- Degree days count from the season start, as in `fc/forecast/`. Nothing is stored.
- Query param `?format=json-ld` (default) or `?format=json` controls the response shape.

### Response Format

All endpoints support two response shapes, selected via the `?format=` query parameter.

**`?format=json-ld`** (default) — OpenAGRI JSON-LD envelope:

```json
{
  "@context": { ... },
  "@graph": [
    {
      "@type": ["ObservationCollection"],
      "description": "Fuzzy risk for Venturia inaequalis (Apple scab)",
      "observedProperty": {
        "name": "Venturia inaequalis",
        "commonName": "Apple scab"
      },
      "hasMember": [
        {
          "@type": ["Observation", "PestInfestationRisk"],
          "phenomenonTime": "2024-06-01",
          "hasSimpleResult": "62.3",
          "riskClass": "High",
          "meta": "best_rule=High mu=0.78 mu_pheno=1.00 streak=4d wh=11h"
        }
      ]
    }
  ]
}
```

**`?format=json`** — flat array of records, one entry per (pest, day) pair:

```json
[
  {
    "date": "2024-06-01",
    "scientific_name": "Venturia inaequalis",
    "common_name": "Apple scab",
    "risk_score": 62.3,
    "risk_class": "High",
    "detail": "best_rule=High mu=0.78 mu_pheno=1.00 streak=4d wh=11h"
  }
]
```

The `meta` / `detail` field contains debug information: best-matched rule, fuzzy activation degree (`mu`), phenological scaling factor (`mu_pheno`), consecutive wet-day streak, and leaf-wetness hours.

# Contribution
See the [contributing guide](CONTRIBUTING.md). Please report security problems privately, as described in [SECURITY.md](SECURITY.md), and follow the [code of conduct](CODE_OF_CONDUCT.md).

The fuzzy risk models (biological parameters, fuzzy rule sets, and domain expertise on pest and disease modelling) are the iAgro Pest & Disease Fuzzy Risk Model of **[Agrobit srl](https://agrobit.ag/en/)**, version 3.0, made in the SmartCherry project (OpenAgri Open Call, SIP10). Agrobit's package is in `app/iagro_pdm/` exactly as published (Apache-2.0, with its own README, developer guide and bibliography) and calculates those models; the potato and sugar beet models were added by VLF. None of the models is field-validated: use their results as an indication of risk, together with field monitoring. [MODELS.md](MODELS.md) lists every model with who made it, where its values come from and how far it has been checked; a model added through the API needs an author and a citation.

# License
This project code is licensed under the Apache License 2.0, see the [LICENSE](LICENSE) file for more details.
