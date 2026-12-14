# Developer guide

What changed in the code and data of the iAgro Pest & Disease Fuzzy Risk Model
from version 2.0 to version 3.0 (the December 2026 revision), and how to bring
it into the application.
For what the model does and how to run it, see [`README.md`](README.md).

> The method of the revision has not yet been approved by an agronomic expert.
> This guide describes what is in the code. It does not authorise a release.

## 1. What to take

| File | Status with respect to version 2.0 |
|---|---|
| `risk_model.py` | Changed |
| `config.py` | Changed: new settings, all with a switch |
| `pest.json` | Changed: 58 → 71 entries, 19 → 21 crops |
| `db_crops_PDM_v3.xlsx` | Replaces `db_crops_PDM_v2.xlsx`: 277 → 360 rules, 84 reference rows |
| `test_model_v4.py` | Changed: 117 checks |
| `requirements.txt` | `requests` added (it was already needed by `weather_api.py`) |
| `main.py`, `chart.py` | Only the version label (v3.0) and, in `main.py`, the name of the rule base in an error message |
| `weather_api.py` | The access data of the weather service are read from the environment variables `OPENAGRI_USERNAME`, `OPENAGRI_PASSWORD`, `OPENAGRI_CLIENT_ID`, `OPENAGRI_CLIENT_SECRET`; nothing else changed |
| `weather_data.xlsx` | Unchanged |
| `run_openmeteo.py`, `run_openmeteo.bat` | New: test on any site with Open-Meteo weather (see `README.md`). Not part of the engine |

`pest.json` and `db_crops_PDM_v3.xlsx` are the source of truth for the entries:
edit them directly and record the reason in the `note` of the entry and in the
sheet `Scientific References`.

Every change in the code carries a comment that starts with `Update 2026-12`,
`update 2026-12` or `FIX`.

## 2. Changes in `risk_model.py`, by function

| Function | Change |
|---|---|
| `_parse_rainfall_range` (new) | Reads `<x mm` as a maximum and `a-b mm` as a range; a cell that cannot be read gives a warning |
| `load_rules` | Each rule also has `rain_max` |
| `load_pest_config` | Reads the new keys `pheno_margin_gdd`, `generation_model`, `phenology_window_gdd_sine`, `pheno_margin_gdd_sine` |
| `compute_features` | Missing weather: temperature and humidity interpolated, rain set to zero, column `meteo_imputed`, error if a variable is missing altogether. New columns `gdd_sine_<lower>_<upper>` (single-sine degree-days cumulated from 1 January) and `gdd_sine_<lower>_<upper>_7d` (sum of the last 7 days); `gdd_mean_<lower>` and `gdd_mean_<lower>_7d` are the same sums with the daily mean. The window columns `gdd_cum_<base>b` follow `GDD_METHOD` |
| `membership_humidity`, `membership_temp` | Minimum width of the soft edge (`FUZZY_MIN_TRANSITION_RH`, `FUZZY_MIN_TRANSITION_T`) |
| `membership_rainfall` | Stays at 1 above the minimum; handles a maximum |
| `membership_phenology` | Margin never below zero; absolute margin per entry; margin capped at a fraction of the boundary value |
| `score_day` | Residual Low rule; rules of the same class merged with the maximum; Mamdani centroid as an option; at the top, the branch of the generation model |
| `score_generation`, `_dd_sine`, `_dd_above`, `_norm_cdf`, `_gdd_daily` (new) | Generation model and single-sine degree-days |
| `persistent_alert`, `add_persistent_alert` (new) | Persistent alert |
| `run_model` | Output columns `meteo_imputed`, `persistent_alert` and `optimal_conditions` |
| `_PATHOGEN_KEYWORDS` | Added `Sclerotinia`, `Coniella`, `Xanthomonas`, `Oidium` |

## 3. Outputs

`score_day` returns `score`, `risk_class`, `detail`, as before. What is new:

- with no active rule the score is 10 (Low), not 0;
- for generation entries `detail` starts with `generation model:` and gives the
  generation, the share hatched and the degree-days; an estimated generation adds
  `extrapolated generation`. The scores are fixed: High 85, Moderate 50, Low 10,
  Out of season 0.

`run_model` adds three columns:

- `meteo_imputed` (boolean): the weather of the day was filled in;
- `persistent_alert` (boolean): High on at least `PERSISTENT_ALERT_MIN_HIGH` of
  the last `PERSISTENT_ALERT_DAYS` days of the same entry. `persistent_alert(list
  of classes)` can also be called on its own;
- `optimal_conditions` (boolean): the class is High and the daily mean
  temperature lies inside `t_optimal_min`–`t_optimal_max` of the entry. Score
  and class do not change. Always false for the entries of the generation model.

## 4. Settings in `config.py`

| Setting | Adopted | Version 2.0 | Effect |
|---|---|---|---|
| `FIX_RESIDUAL_RULE`, `RESIDUAL_RULE_SCORE` | `True`, 10 | `False` | What the rules do not cover goes to a Low rule |
| `FIX_RAIN_SATURATING` | `True` | `False` | Rain above the minimum does not lower the risk |
| `FIX_RAIN_PARSER`, `RAIN_UPPER_RAMP` | `True`, 1.6 | `False` | Maximum and range of rain are read |
| `FIX_PHENO_MARGIN_CLAMP` | `True` | `False` | The window margin does not start below zero |
| `FIX_MISSING_DATA` | `True` | `False` | Missing weather is declared |
| `FUZZY_AGGREGATION` | `"max"` | `"sum"` | A duplicated rule does not count twice |
| `FUZZY_MIN_TRANSITION_RH` | 5.0 | 0.0 | Soft edge of humidity at least 5 points wide |
| `FUZZY_MIN_TRANSITION_T` | 1.5 | 1.5 | Unchanged |
| `PHENO_MARGIN_BOUNDARY_FRAC`, `PHENO_MARGIN_MIN_GDD` | 0.25, 50 | `None` | Window margin tied to the boundary value |
| `PHENO_MARGIN_MAX_GDD` | `None` | `None` | Tested at 100, not adopted |
| `FUZZY_DEFUZZ`, `MAMDANI_OUTPUT_HALFWIDTH` | `"wavg"`, 40 | `"wavg"` | `"centroid"` tested, not adopted |
| `RISK_THRESHOLD_HIGH` | 65 | 65 | 75 tested, not adopted |
| `GDD_METHOD` | `"sine"` | `"mean"` | Window degree-days with the single sine; the windows are read from `phenology_window_gdd_sine` |
| `GENERATION_MODEL` | `True` | absent | Turns the generation model on |
| `GENERATION_THRESHOLDS` | (10.0, 31.1), (7.2, 32.2), (12.0, 99.0), (10.0, 99.0), (10.85, 30.0) | absent | Threshold pairs for which degree-days are computed. A pair used in `pest.json` must be listed here |
| `GENERATION_HIGH`, `GENERATION_MODERATE` | (0.05, 0.25), (0.25, 0.95) | absent | Shares hatched for High and Moderate |
| `GENERATION_SCORES` | High 85, Moderate 50, Low 10 | absent | Scores of the classes |
| `GENERATION_MIN_DD_7D` | 7.0 | absent | Stalled generation: Low |
| `PERSISTENT_ALERT_DAYS`, `PERSISTENT_ALERT_MIN_HIGH` | 30, 21 | absent | Persistent alert; 0 or `None` turns it off |
| `RULES_EXCEL` | `db_crops_PDM_v3.xlsx` | `db_crops_PDM_v2.xlsx` | Rule base |

With all `FIX_*` set to `False`, `FUZZY_AGGREGATION = "sum"`,
`FUZZY_MIN_TRANSITION_RH = 0.0`, `PHENO_MARGIN_BOUNDARY_FRAC = None`,
`GDD_METHOD = "mean"`, `GENERATION_MODEL = False` and
`PERSISTENT_ALERT_MIN_HIGH = 0` the engine behaves as version 2.0 on the same
rules, apart from the list of recognised pathogens.

## 5. Data format

New optional keys in `pest.json`:

- `phenology_window_gdd_sine`, `pheno_margin_gdd_sine`: window and margin in
  single-sine degree-days, used when `GDD_METHOD = "sine"`. They were obtained by
  converting the windows of version 2.0 at the reference weather series of the
  model. A new window must be written in single-sine degree-days. Entries active
  all year have no such key and use `phenology_window_gdd` = [0, 9999].
- `pheno_margin_gdd`: margin of the window in degree-days.
- `min_wetness_hours_critical` (existing key): now also set for brown rot (10),
  black rot (9), cercospora leaf spot of olive (12); 20 for leaf curl on peach
  fruits. Grey mould (vine, kiwi, pomegranate): 12 instead of 15.
- `generation_model`: `thresholds` [lower, upper]; `first_flight` {`centre`,
  `spread`} (optional); `larvae` [{`generation`, `centre`, `spread`,
  `extrapolated`}]; `season_end` (true: Low after the last generation; false:
  weather rules); `dd_method` (optional: `"mean"` uses the daily mean in place of
  the single sine, as for the honeydew moth). Present in 9 entries.
- `monitoring_required`: true in 5 entries (see section 7).
- Cherry fruit fly: window changed to [600, 1450] degree-days from 1 January
  (`phenology_window_gdd_sine`; [580, 1430] in `phenology_window_gdd`).
- `min_wetness_hours_critical`: also set for coffee leaf rust (12), in place of
  the key `min_free_water_hours`, which the engine never read.
- `source`, `note`, `status`, `evidence_level`, `pheno_bbch_start`,
  `pheno_bbch_end`: descriptive, not read by the engine.

The keys of version 2.0 that the engine did not read (`gdd_first_flight`,
`gdd_first_generation` and similar, `goidanich_rule`, `two_fifteens_rule`,
`wetness_effect`, `t_upper_threshold`, `pheno_fuzzy_margin`,
`min_free_water_hours`) were **removed** from `pest.json`; their values are
recorded in the note of each entry. `t_optimal_min` and `t_optimal_max` are read
only to fill the output column `optimal_conditions`.

Rule base: same structure as version 2.0. Weather input: daily, with maximum and
minimum temperature, mean humidity and rain. The generation model uses maximum
and minimum only.

## 6. Tests

`python test_model_v4.py`: 117 checks, all must pass. The tests read
`weather_data.xlsx`, `pest.json` and `db_crops_PDM_v3.xlsx` from the folder of
the script.

## 7. What the application has to do

| Point | Action |
|---|---|
| Column `persistent_alert` | When true, show a monitoring notice in place of a plain High: the weather has been favourable almost all the time and the alert does not tell one day from another |
| Column `optimal_conditions` | Optional: mark the High days with the most favourable temperature. It carries no extra alert level |
| Field `monitoring_required` (5 entries) | Show next to the alert that field monitoring (traps or scouting) is needed. Wording to be agreed with R&D |
| Score 10 in place of 0 with no active rule | Check any logic that tested `score == 0` |
| Brown marmorated stink bug removed (hazelnut) | Remove or hide the entry in the application: its rules and its translation row are no longer in the rule base |
| Class `Out of season` | Unchanged, but returned more often by generation entries before the first flight |
| Weather source | The generation model was calibrated with a gridded reanalysis. A constant bias of 1 °C moves the dates by 8 to 10 days: use the same source or recalibrate on the production source |

## 8. Known issues

| Issue | What to do |
|---|---|
| Access data of the weather service | No longer in the code: set the four `OPENAGRI_*` environment variables in the deployment |
| Comments in `risk_model.py` still describe the engine as Mamdani | Correct the texts: the score is a weighted mean of three class scores |
| Duplicated rain rules in some entries | With `FUZZY_AGGREGATION = "max"` they do not count twice; clean the data when convenient |
| Fire blight (*Erwinia amylovora*) is scored with the daily values used for insects | Choice of the original authors, left as it is |
| Southern hemisphere | `GDD_RESET_MONTH` moves the start of the windows; the generation model always starts on 1 January |
| Olive moth: `detail` says `larvae of generation` although the curve describes egg laying | Make the text configurable per entry |
| `min_wetness_hours_critical` is one number per entry, while the wetness needed changes with temperature (black rot: 6 to 24 hours) | Consider a temperature–hours table per entry |
| The base of the window degree-days is rounded to the integer in the column name (12.26 and 12.5 share the column of 12) | Already in version 2.0; to be fixed |
| Names of keys and entries in `pest.json` (for example `Plasmopora`) | Not renamed, so as not to break the application |
| The pathogen/insect distinction depends on name keywords (`_PATHOGEN_KEYWORDS`) | A new pathogen whose name has none of the keywords is scored as an insect: add the keyword |

## 9. Suggested order of integration

The blocks are independent and each has its own switch:

1. engine defects (`FIX_*`);
2. rule logic (`FUZZY_AGGREGATION`, `FUZZY_MIN_TRANSITION_RH`, `PHENO_MARGIN_BOUNDARY_FRAC`);
3. entry data (`pest.json`, rule base) together with `GDD_METHOD = "sine"`, because the windows are stored in single-sine degree-days;
4. persistent alert and monitoring notice;
5. generation model (`GENERATION_MODEL`), last and only once the weather source has been checked.

## 10. Open points to check with the application team

- Which weather source and which resolution the application uses in production.
- Whether the application reads keys of `pest.json` or output columns that changed here.
