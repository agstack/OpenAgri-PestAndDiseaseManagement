# iAgro Pest & Disease Fuzzy Risk Model (PDM)

Agrobit S.r.l. — SmartCherry sub-innovation project (SIP10, code RZTHQ),
OpenAgri Open Call, Horizon Europe Grant Agreement No. 101134083.

Open-source, multi-crop rule-based engine that estimates the **daily risk of
pests and diseases** from weather data and crop season. It provides the decision
logic of the OpenAgri Pest & Disease Management service integrated into iAgro.

> **Version 3.0 (December 2026).** With respect to version 2.0 it has engine
> fixes, a reviewed rule logic, corrected thresholds, two new crops and a
> generation model for insects ("the revision" in this document). All tests pass
> (117 checks). **Version 3.0 is not field-validated**: it rests on published
> literature, on public monitoring data from one Italian region and on the
> outputs of regional forecasting models. An agronomic expert review is required
> before the results are used for advice to growers. See
> [Validation status and limits](#validation-status-and-limits).

## Contents

1. [What it does](#what-it-does)
2. [Install](#install)
3. [Run](#run)
4. [Files](#files)
5. [Inputs](#inputs)
6. [Outputs](#outputs)
7. [How the model works](#how-the-model-works)
8. [Crops and entries](#crops-and-entries)
9. [Configuration](#configuration)
10. [Use as a library](#use-as-a-library)
11. [Tests](#tests)
12. [What changed from version 2.0](#what-changed-from-version-20)
13. [Validation status and limits](#validation-status-and-limits)
14. [Add or change an entry](#add-or-change-an-entry)
15. [References, licence, funding](#references-licence-funding)

## What it does

For every day and every configured crop–pest pair the model returns a score from
0 to 100 and a class:

| Class | Score | Meaning |
|---|---|---|
| Out of season | 0 | The crop is outside the period in which the pest matters |
| Low | below 30 | Weather unfavourable |
| Moderate | 30–64 | Weather partly favourable: increase monitoring |
| High | 65–100 | Weather strongly favourable |

It covers **21 crops and 71 crop–pest entries** (360 rules). The alert says that
the weather is favourable to the pest. It does not say that the pest is present:
inoculum, pest pressure, variety and treatments are not inputs of the model.

## Install

Python 3.10 or later.

```bash
python -m venv venv && source venv/bin/activate    # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

Packages: pandas, numpy, openpyxl, xlrd, matplotlib, reportlab, requests
(`requests` is needed only to read weather from the OpenAgri service).

## Run

```bash
python main.py --weather-file --all            # all crops, weather from weather_data.xlsx
python main.py --weather-file --crop Olive     # one crop
python main.py --weather-file --crop Olive Vineyard --no-report   # several crops, no PDF
python main.py --weather-file                  # interactive choice of the crops
python main.py --all                           # weather from the OpenAgri weather service
python main.py --weather-file --all --validate # also prints summary statistics
```

Without `--weather-file` the weather is read from the OpenAgri weather service
through `weather_api.py`. The access data are not written in the code: set the
environment variables `OPENAGRI_USERNAME`, `OPENAGRI_PASSWORD`,
`OPENAGRI_CLIENT_ID` and `OPENAGRI_CLIENT_SECRET` before running. Without them
the program stops with a message; `--weather-file` needs no access data.

### Test on a site with Open-Meteo weather

`run_openmeteo.py` runs the model on any place and year with weather from the
Open-Meteo historical archive (the weather source used to calibrate the
generation model).

```bash
python run_openmeteo.py --place "Silvi" --year 2026 --crop Vineyard Olive
python run_openmeteo.py --lat 42.55 --lon 14.11 --name Silvi --year 2026 --all
```

The place name is resolved to coordinates by the Open-Meteo geocoding service:
the script prints the places found and uses the first one, so check that it is
the right one. Use `--country` for places outside Italy. The year is always read
from 1 January. The archive lags a few days behind, so the last week of a
running year is missing. Results go to `output/<place>_<year>/`:

| File | Content |
|---|---|
| `pest_risk_report_<place>_<year>.pdf` | The report |
| `sintesi.csv` | One row per crop and pest: High and Moderate days, first and last High day, days of persistent alert |
| `risk_results.csv` | Daily results |
| `meteo_giornaliero.csv` | Daily weather given to the model |
| `openmeteo_<place>_<year>.json` | Weather as downloaded; `--from-json` repeats the run without the download |

On Windows, `run_openmeteo.bat` asks for place, year and crops, prepares a
Python environment the first time and opens the report. Python 3.10 or later
must be installed. Check the terms of use of Open-Meteo before any use of its
data other than testing.

## Files

| File | Content |
|---|---|
| `main.py` | Command line: crop selection, run, summary, outputs |
| `risk_model.py` | The engine: loading, features, rule scoring, generation model, `run_model` |
| `config.py` | All settings: paths, thresholds, switches of the 2026-12 revision |
| `pest.json` | Parameters of each crop–pest entry (season window, wetness, generation model, sources, notes) |
| `db_crops_PDM_v3.xlsx` | Rule base and reference table (four sheets, see [Inputs](#inputs)) |
| `weather_data.xlsx` | Example daily weather (two seasons), used by the tests |
| `weather_api.py` | Client of the OpenAgri weather service |
| `run_openmeteo.py`, `run_openmeteo.bat` | Test on any site with Open-Meteo weather |
| `chart.py` | PDF report |
| `test_model_v4.py` | Tests (117 checks) |
| `BIBLIOGRAPHY.md` | Sources behind thresholds, methods and models |
| `DEVELOPER_GUIDE.md` | What changed in the code and how to integrate it |
| `LICENSE` | Apache License 2.0 |

## Inputs

### Weather

One row per day. Columns (names can be remapped in `config.py`, `WEATHER_COLUMNS`):

| Column | Unit |
|---|---|
| `date` | day (format detected automatically) |
| `temp_max`, `temp_min` | °C |
| `humidity` | daily mean relative humidity, % |
| `rainfall` | mm per day |

Give the model the whole year from 1 January: season windows and the generation
model accumulate degree-days from that date. Missing temperature or humidity
values are interpolated, missing rain is set to zero, and the days concerned are
marked in the column `meteo_imputed`. A variable that is missing altogether stops
the run.

### Rule base: `db_crops_PDM_v3.xlsx`

| Sheet | Content |
|---|---|
| `PDM Rules` | One rule per row: crop, pest, humidity, temperature, minimum rainfall, risk level, basis |
| `Risk Classification Guide` | The classes and the recommended action |
| `Traduzione` | Latin, Italian and English names |
| `Scientific References` | Parameter, value and source for each pest (see `BIBLIOGRAPHY.md`) |

How rule cells are written:

| Cell | Examples | Meaning |
|---|---|---|
| Humidity | `>70%`, `<60%`, `50-70%`, `whatever` | Range of relative humidity |
| Temperature | `15<=T<=25`, `25<T<=30`, `T<10`, `T>32`, `whatever` | Range of temperature, °C |
| Rainfall | `3 mm`, `<5 mm`, `2-10 mm`, `whatever` | Minimum (or maximum, or range) of rain cumulated over 3 days |
| Risk level | `High`, `Moderate`, `Low` | Class the rule points to |

The pest name is `Latin name, common name`. The part before the comma is the key
used in `pest.json`.

### Entry parameters: `pest.json`

`pest.json` is organised as crop → pest key → parameters.

| Key | Read by the engine | Meaning |
|---|---|---|
| `t_base`, `pheno_t_base` | yes | Base temperature of the degree-days |
| `phenology_window_gdd` | yes, when `GDD_METHOD = "mean"` | Season window, degree-days from 1 January |
| `phenology_window_gdd_sine`, `pheno_margin_gdd_sine` | yes, when `GDD_METHOD = "sine"` (default) | The same window and its margin in single-sine degree-days |
| `pheno_margin_gdd` | yes | Width of the soft edge of the window |
| `ignore_rain_rule` | yes | The rain column of the rules is ignored |
| `min_wetness_hours_critical` | yes | Estimated wetness needed for High (see below) |
| `humidity_window_days` | yes | Days of the moving average for pathogens (default 3) |
| `generation_model` | yes | Insect generation model (see below) |
| `t_lethal_min`, `t_lethal_max` | yes | Beyond these temperatures the score is reduced |
| `t_optimal_min`, `t_optimal_max` | yes (output only) | Optimum of the entry: feeds the column `optimal_conditions`, not the score |
| `monitoring_required` | no (for the app) | The alert must be shown with a monitoring notice |
| `source`, `note`, `status`, `evidence_level`, `pheno_bbch_start`, `pheno_bbch_end` | no | Documentation of the entry |

The `note` of each entry records what was changed in the 2026-12 revision, on
which source, and which values are assumptions.

## Outputs

`main.py` writes to `output/`:

- `risk_results.csv`: one row per day, crop and pest, with the weather of the day,
  the derived features, `risk_score`, `risk_class`, `detail`, `meteo_imputed`,
  `persistent_alert` and `optimal_conditions`;
- `pest_risk_report.pdf`: the report (skipped with `--no-report`).

`detail` explains the result: active rules, season window, or, for generation
entries, generation, share of larvae hatched and degree-days.

## How the model works

For each day and each entry the engine goes through these steps.

1. **Features.** Daily mean temperature, moving averages, rain cumulated over 3
   days, estimated leaf wetness, degree-days. For pathogens (recognised by name)
   temperature and humidity are averaged over the last days (3 by default) and a
   small correction is applied for very dry or nearly saturated air; for insects
   the values of the day are used.
2. **Insect generation model**, only for the entries that have one: see below. If
   it gives a result the next steps are skipped.
3. **Rules.** Each rule has a temperature range, a humidity range and, unless the
   entry ignores rain, a rain condition. Each condition gives a degree of truth
   between 0 and 1, with soft edges (at least 1.5 °C and 5 humidity points wide).
   The rule is as true as its weakest condition.
4. **Score.** Rules of the same class are merged by taking the strongest. The
   score is the weighted mean of the class scores (High 100, Moderate 50, Low 10),
   the weights being the degrees of truth. What no rule covers counts as Low.
   This is a zero-order Sugeno scheme. Version 2.0 described it as Mamdani: a
   strict Mamdani centroid was tested in the revision and not adopted, because
   it gave the same agreement with field surveys and larger jumps.
5. **Wetness.** Entries with `min_wetness_hours_critical` reach High only when
   the estimated wetness of the day is at least that long; otherwise the result
   is capped at Moderate. Wetness is estimated, not measured:

   | Daily mean humidity | Hours | | Rain of the day | Hours added |
   |---|---|---|---|---|
   | 92% or more | 20 | | 5 mm or more | 6 |
   | 85% or more | 16 | | 1 mm or more | 4 |
   | 75% or more | 10 | | 0.1 mm or more | 2 |
   | 65% or more | 5 | | | |

6. **Season window.** The score is multiplied by a factor that is 1 inside the
   window of the entry and falls to 0 outside it, with a soft edge (12% of the
   window width, capped at a quarter of the boundary value and never below 50
   degree-days). The window is expressed in degree-days from 1 January, computed 
   with the single-sine method on daily minimum and maximum. Outside the window 
   the class is Out of season.
7. **Class.** High from 65, Moderate from 30, otherwise Low.

### Insect generation model

Nine entries have a `generation_model` block. Degree-days are accumulated from
1 January with the single-sine method and a horizontal cut-off at the upper
threshold, or with the daily mean where the source of the model used it. The hatching of each generation is a normal curve on degree-days
(`centre`, `spread`).

| Share of the generation hatched | Class |
|---|---|
| before the first flight | Out of season (Low for the entries without a first-flight curve) |
| 5% to 25% | High (score 85): the start of hatching, when action matters |
| 25% to 95% | Moderate |
| between two generations | Low |
| after the last generation | Low if `season_end` is true, otherwise the weather rules |

If development has almost stopped (fewer than 7 degree-days in 7 days) a
generation in progress gives Low.

| Entries | Thresholds, °C | Basis |
|---|---|---|
| Codling moth (apple, pear) | 10.0 / 31.1 | Calibrated on the outputs of the Emilia-Romagna regional models, 2021–2026 |
| Peach twig borer (apricot, plum) | 10.0 / 31.1 | As above |
| Oriental fruit moth (plum) | 7.2 / 32.2 | As above |
| Honeydew moth (vineyard, pomegranate) | 12.0 / none | Literature only, Turkey; not calibrated. Degree-days by daily mean, as in the source (`dd_method`) |
| White peach scale (kiwi) | 10.0 / none | Literature only, New Jersey; not calibrated |
| Olive moth (olive) | 10.85 / 30.0 | Literature only, southern Spain; not calibrated |

The third generation of the three calibrated species is extrapolated; the
generations of the literature-only entries are all marked `extrapolated`.

### Persistent alert

`run_model` adds the column `persistent_alert`: true when High was reached on at
least 21 of the last 30 days. Where the weather is favourable almost all the time
(humid tropics, insects with overlapping generations) a High every day does not
tell one day from another. The application should then show a monitoring notice
in place of a plain High. The same holds for the five entries marked
`monitoring_required` in `pest.json` (four insects with overlapping generations
and the cherry fruit fly, whose emergence changes with the site).

The column `optimal_conditions` is true on the High days whose daily mean
temperature lies inside the optimum of the entry (`t_optimal_min`,
`t_optimal_max`). It does not change score or class: the application can use it
to tell the most favourable days among the High ones. It is always false for the
entries of the generation model.

## Crops and entries

G = generation model; W = wetness needed for High (hours); M = monitoring notice.

| Crop | Entries |
|---|---|
| Almond | Green peach aphid; peach leaf curl (W 15); brown rot (W 10); flat-headed rootborer; almond false tiger |
| Apple | Codling moth (G); apple scab (W 6) |
| Apricot | Peach twig borer (G); spotted wing drosophila; brown rot (W 10) |
| Avocado | Anthracnose; persea mite; avocado lace bug |
| Banana | Black Sigatoka |
| Cherry | Spotted wing drosophila; brown rot (W 10); cherry fruit fly (M) |
| Citrus | Green citrus aphid; Mediterranean fruit fly; oriental mite; citrus red mite (M) |
| Cocoa | Frosty pod rot; black pod disease |
| Coffee | Coffee leaf rust (W 12); coffee berry disease |
| Guava | Anthracnose; fruit flies |
| Hazelnut | Brown rot (W 10) |
| Kiwi | Bacterial canker (PSA); grey mould (W 12); Sclerotinia rot; white peach scale (G); light brown apple moth (M) |
| Mango | Anthracnose; fruit flies; powdery mildew |
| Olive | Olive fly; olive moth (G); olive leaf spot (W 12); anthracnose; olive knot; cercospora leaf spot (W 12) |
| Papaya | Anthracnose |
| Peach | Peach leaf curl (W 12.5); green peach aphid; Mediterranean fruit fly; spotted wing drosophila; leaf curl on fruits (W 20); brown rot (W 10) |
| Pear | Codling moth (G); fire blight |
| Pistachio | Alternaria late blight; pistachio psylla |
| Plum | Brown rot (W 10); oriental fruit moth (G); peach twig borer (G) |
| Pomegranate | Heart rot and black spot; Coniella crown and fruit rot; grey mould (W 12); anthracnose; bacterial blight; pomegranate aphid; Mediterranean fruit fly (M); honeydew moth (G); oriental and peach fruit flies (M) |
| Vineyard | Downy mildew; honeydew moth (G); powdery mildew; grey mould (W 12); Phomopsis cane and leaf spot; black rot (W 9) |

Kiwi and pomegranate (14 entries) were added in the 2026-12 revision from
literature only. The brown marmorated stink bug (hazelnut in version 2.0, and a
kiwi entry prepared in the revision) was **removed**: its generations overlap
and the start of its season depends on day length, so no reliable weather-only
model can be given.

## Configuration

All settings are in `config.py`. The switches of the revision can be turned off
one by one to go back to the behaviour of version 2.0.

| Setting | Value | Effect |
|---|---|---|
| `RISK_THRESHOLD_HIGH`, `RISK_THRESHOLD_MODERATE` | 65, 30 | Class limits |
| `WETNESS_HOURS_BY_RH`, `WETNESS_HOURS_BY_RAIN` | see above | Wetness estimate |
| `GDD_RESET_MONTH` | 1 | Month in which the degree-days of the windows restart (7 for the southern hemisphere) |
| `GDD_METHOD` | `"sine"` | Degree-days of the windows: single sine (`"mean"` = daily mean, as in version 2.0) |
| `FIX_RESIDUAL_RULE`, `RESIDUAL_RULE_SCORE` | `True`, 10 | What no rule covers counts as Low |
| `FIX_RAIN_SATURATING`, `FIX_RAIN_PARSER` | `True` | Rain above the minimum does not lower the risk; `<x mm` and `a-b mm` are read correctly |
| `FIX_PHENO_MARGIN_CLAMP`, `FIX_MISSING_DATA` | `True` | Window margin never below zero; missing weather declared |
| `FUZZY_AGGREGATION` | `"max"` | Rules of the same class are merged, not added |
| `FUZZY_MIN_TRANSITION_T`, `FUZZY_MIN_TRANSITION_RH` | 1.5, 5.0 | Minimum width of the soft edges |
| `PHENO_MARGIN_BOUNDARY_FRAC`, `PHENO_MARGIN_MIN_GDD` | 0.25, 50 | Soft edge of the season window |
| `GENERATION_MODEL` | `True` | Turns the generation model on |
| `GENERATION_HIGH`, `GENERATION_MODERATE`, `GENERATION_SCORES` | 5–25%, 25–95%, 85/50/10 | Classes of the generation model |
| `GENERATION_MIN_DD_7D` | 7.0 | Below this development in 7 days a generation gives Low |
| `PERSISTENT_ALERT_DAYS`, `PERSISTENT_ALERT_MIN_HIGH` | 30, 21 | Persistent alert (0 turns it off) |

## Use as a library

```python
from config import RULES_EXCEL, PEST_CONFIG_JSON, WEATHER_EXCEL
from risk_model import load_rules, load_pest_config, load_weather, run_model

rules = load_rules(RULES_EXCEL)
pests = load_pest_config(PEST_CONFIG_JSON)
weather = load_weather(WEATHER_EXCEL)      # or any DataFrame with the five weather columns

results = run_model(rules, pests, weather, filter_crop="Olive")
print(results[["date", "pest", "risk_score", "risk_class", "persistent_alert", "detail"]].tail())
```

`score_day(weather_row, rules_of_the_entry, pest_key, parameters)` scores a
single day and returns `score`, `risk_class` and `detail`.

## Tests

```bash
python test_model_v4.py
```

117 checks: reading of rule cells, membership functions, wetness, season
windows, degree-days, generation model, persistent alert, and the content of the
entries changed in the revision. All must pass.

## What changed from version 2.0

- **Engine defects fixed:** a barely active rule no longer gives the full score;
  rain above the minimum no longer lowers the risk; rule cells such as `<5 mm`
  are read as a maximum; the window margin cannot start below zero; missing
  weather is declared.
- **Rule logic:** rules of the same class are merged instead of added; soft edges
  of at least 5 humidity points; the soft edge of the season window is tied to
  the boundary value.
- **Degree-days of the windows:** single sine on minimum and maximum in place of
  the daily mean; the windows were converted at the reference site of the model.
- **Insect generation model** for nine entries.
- **Wetness needed for High** added to brown rot (six crops), black rot of
  grapevine, cercospora leaf spot of olive and, with a new value, leaf curl on
  peach fruits.
- **Rules or parameters changed on literature** in 32 existing entries, including the
  fruit flies of mango and guava, peach leaf curl, olive fly, olive knot, olive
  leaf spot, pistachio psylla, avocado lace bug. References of version 2.0 with a wrong DOI,
  wrong pages or a wrong attribution were corrected, replaced by a source that
  was read, or removed (section 9 of `BIBLIOGRAPHY.md`).
- **Grey mould:** wetness needed for High lowered from 15 to 12 hours, on
  Ciliberti et al. (2015).
- **Downy mildew of grapevine:** High band from 10 °C instead of 8 °C.
- **Powdery mildew of grapevine:** humidity band from 40–70% to 40–90%, on
  Carroll & Wilcox (2003).
- **Cherry fruit fly:** window of 600–1450 degree-days from 1 January, in place
  of 350–950; monitoring notice.
- **Coffee leaf rust:** High needs 12 hours of estimated wetness.
- **Keys of version 2.0 that the engine did not read** were removed from
  `pest.json`; their values are recorded in the note of each entry.
- **New crops:** kiwi and pomegranate, 14 entries.
- **Removed:** brown marmorated stink bug.
- **New outputs:** `meteo_imputed`, `persistent_alert`, `optimal_conditions`;
  field `monitoring_required` for five entries.

On the example weather series of the model (two seasons), 21.9% of the daily
results of the 55 entries directly comparable with version 2.0 change class, and
their High days go from 5,493 to 3,841. In version 2.0 two entries were High on
more than 300 days out of 731 (up to 514); in this version none is (at most 237).
Figures computed on 11/12/2026 on the files of this folder; the two peach leaf
curl entries are left out because they share one name in version 2.0.

## Validation status and limits

What was measured during the revision:

- **Olive fly, Tuscany.** The rules were compared with 21,056 public monitoring
  surveys of 2020–2025. With the High band at 20–28 °C adopted here, 77% of the
  surveys with active infestation of 5% or more were preceded by at least 4 High
  days in the previous 14, and so were 68% of the surveys without infestation.
  The agreement is weak (rank correlation 0.14). A band of 20–26 °C gave 73%,
  54% and 0.20; a band of 20–30 °C gave 77%, 74% and 0.10.
- **Generation model.** The curves of codling moth, peach twig borer and
  oriental fruit moth reproduce the outputs of the Emilia-Romagna regional models
  with a mean error of 2.7 to 4.1 days on a year left out, and of 2.4 to 2.8 days
  in three other provinces. These are model outputs, not trap catches or field
  counts.
- **Grapevine downy mildew, Tuscany.** The weekly agreement between alerts and
  regional surveys is weak (rank correlation about 0.3).
- **Season stages.** A degree-day threshold from 1 January did not predict the
  stages of grapevine and olive, nor the start of olive fly infestation, better
  than a fixed calendar date.

Limits to keep in mind:

- **No field validation** for 69 of the 71 entries. Kiwi and pomegranate have
  never been compared with observations.
- **Assumed values.** Where the literature gives no threshold, the value in the
  model is an assumption, stated in the `note` of the entry. This is the case of
  the wetness of cercospora leaf spot of olive, the rain condition of *Coniella*,
  the temperature range of olive knot, the spread of the hatching curves of the
  literature-only generation models, and the 21-in-30 rule of the persistent
  alert.
- **Classes are sensitive to small weather errors.** With ±1 °C about a quarter
  of the Moderate or High days change class; 52 of the 71 entries are above the
  threshold used to flag this. The generation model is the most sensitive: a
  constant bias of 1 °C moves the start of hatching by 8 to 10 days. Its
  calibration holds for the weather source used (a gridded reanalysis) and must
  be checked on the source used in production.
- **Wetness is estimated** from daily humidity and rain. A single number per
  entry is used, although the wetness needed for infection changes with
  temperature.
  The table from daily mean humidity to hours is an assumption of the model:
  the reference for the principle (Sentelhas et al. 2008) works on hourly
  humidity and shows that the best threshold changes by site (83–92%), with
  wetness overestimated in Florence by the fixed threshold of 90%. The table
  has to be checked against a wetness sensor before use in the field.
- **Humid tropics.** For banana, cocoa, coffee, mango, guava and papaya the
  conditions of the rules are met almost every day in humid tropical areas
  (up to 365 High days a year in the test areas). The persistent alert signals
  it; it does not make the alert informative.
- **Southern hemisphere.** `GDD_RESET_MONTH` moves the start of the windows; the
  generation model always starts on 1 January.
- **Olive knot.** High marks rain able to spread the bacterium (about 48 days a
  year between January and May in the Tuscan test sites). Infection also needs
  fresh wounds, which the model does not see.
- **Reuse of data.** The monitoring data, regional bulletins and gridded weather
  used for calibration are not in this folder. Their conditions of reuse must be
  checked before any redistribution.

## Add or change an entry

1. Add or edit the rules of the pest in the sheet `PDM Rules` of
   `db_crops_PDM_v3.xlsx` (name as `Latin name, common name`). Cover the whole
   temperature range, including a Low rule at both ends.
2. Add or edit the entry in `pest.json` under the crop, using the Latin name as
   key. Set at least `t_base`, `phenology_window_gdd_sine` and, for pathogens
   that infect without rain, `ignore_rain_rule`.
3. Write the source of every value in the sheet `Scientific References` and in
   the `source` and `note` of the entry. Mark assumed values as such.
4. Run `python test_model_v4.py`, then run the model on at least one full year of
   local weather and check how many High days it gives and when.

A pathogen is treated as such (moving averages, humidity correction) only if its
name contains one of the words listed in `_PATHOGEN_KEYWORDS` in `risk_model.py`.

## References, licence, funding

Sources: [`BIBLIOGRAPHY.md`](BIBLIOGRAPHY.md). Code changes and integration:
[`DEVELOPER_GUIDE.md`](DEVELOPER_GUIDE.md).

Apache License 2.0 — see [`LICENSE`](LICENSE). Copyright 2026 Agrobit S.r.l.,
Via Fiume 11, 50123 Firenze (FI), Italy.

Developed within the SmartCherry sub-innovation project (SIP10, code RZTHQ)
funded by the OpenAgri Open Call under the European Union's Horizon Europe
research and innovation programme, Grant Agreement No. 101134083.
