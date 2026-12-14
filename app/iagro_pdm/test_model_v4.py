import sys
from pathlib import Path
import numpy as np
_HERE = Path(__file__).resolve().parent   # update 2026-12: was Path('/tmp')
sys.path.insert(0, str(_HERE))
from risk_model import (
    _parse_temp, _parse_humidity, _parse_rainfall,
    membership_temp, membership_humidity, membership_rainfall, membership_phenology,
    load_rules, load_pest_config, load_weather, compute_features, score_day, run_model
)
from config import RISK_THRESHOLD_HIGH, RISK_THRESHOLD_MODERATE, RULES_EXCEL

passed = failed = 0

def check(name, got, expected, tol=1e-6):
    global passed, failed
    if isinstance(expected, tuple):
        try:    ok = all(abs(g - e) < tol for g, e in zip(got, expected))
        except: ok = (got == expected)
    else:
        try:    ok = abs(float(got) - float(expected)) < tol
        except: ok = False
    if ok:  passed += 1; print(f'  [PASS] {name}')
    else:   failed += 1; print(f'  [FAIL] {name}: got={got!r} expected={expected!r}')

def check_ge(name, got, threshold):
    global passed, failed
    if float(got) >= float(threshold):
        passed += 1; print(f'  [PASS] {name} ({got} >= {threshold})')
    else:
        failed += 1; print(f'  [FAIL] {name}: got={got!r} expected >= {threshold}')

def check_lt(name, got, threshold):
    global passed, failed
    if float(got) < float(threshold):
        passed += 1; print(f'  [PASS] {name} ({got} < {threshold})')
    else:
        failed += 1; print(f'  [FAIL] {name}: got={got!r} expected < {threshold}')

BASE = _HERE
rules  = load_rules(BASE / RULES_EXCEL)   # update 2026-12: file name from config.py
pests  = load_pest_config(BASE / 'pest.json')
wx     = load_weather(BASE / 'weather_data.xlsx')
wx_f   = compute_features(wx)

def make_row(**kwargs):
    row = wx_f.iloc[150].copy()
    for k, v in kwargs.items():
        row[k] = v
    return row

# ══════════════════════════════════════════════════════════════════════════════
print('=== 1. Vineyard crop label ===')
vin_rules  = [r for r in rules if r['crop'] == 'Vineyard']
grape_rules = [r for r in rules if r['crop'] == 'Grape']
check('Vineyard rules loaded', float(len(vin_rules) > 0), 1.0)
check('No legacy Grape rules', float(len(grape_rules) == 0), 1.0)
print(f'  Vineyard rules: {len(vin_rules)} (legacy Grape rules remaining: {len(grape_rules)})')

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 2. pheno_t_base — Erwinia amylovora ===')
erp = pests.get(('Pear','Erwinia amylovora'))
check('Erwinia pheno_t_base=5', erp.get('pheno_t_base'), 5)
check('Erwinia t_base=18 unchanged', erp['t_base'], 18.0)
# pheno_frac_lo/hi may be None (uses model default PHENO_FUZZY_MARGIN_FRAC)
check('Erwinia pheno_frac_lo is None or float', float(erp['pheno_frac_lo'] is None or isinstance(erp['pheno_frac_lo'], float)), 1.0)
erw_rules = [r for r in rules if r['crop']=='Pear' and 'Erwinia' in r['pest']]
jan_row = wx_f[wx_f['date'].dt.month == 1].iloc[5].copy()
res_jan_erw = score_day(jan_row, erw_rules, 'Erwinia amylovora', erp)
print(f'  Erwinia Jan GDD_5b={jan_row["gdd_cum_5b"]:.0f} → {res_jan_erw["risk_class"]} (score={res_jan_erw["score"]:.1f})')
apr_row = wx_f[(wx_f['date'].dt.month == 4) & (wx_f['gdd_cum_5b'] > 150)].iloc[0].copy()
apr_row['temp_avg'] = 22.0; apr_row['temp_avg_7d'] = 22.0
apr_row['humidity'] = 92.0; apr_row['humidity_7d'] = 92.0
apr_row['rain_3d'] = 8.0; apr_row['rainfall'] = 8.0
res_apr_erw = score_day(apr_row, erw_rules, 'Erwinia amylovora', erp)
print(f'  Erwinia Apr T=22 RH=92 → {res_apr_erw["risk_class"]} (score={res_apr_erw["score"]:.1f})')
check_ge('Erwinia in April can score above Low', res_apr_erw['score'], 10.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 3. Taphrina deformans — corrected phenological window ===')
# update 2026-12: key renamed 'Taphrina deformans (fruits)' so that it matches the rule name
tp_fruits = pests.get(('Peach','Taphrina deformans (fruits)'))
tp_shoots = pests.get(('Peach','Taphrina deformans'))
check('Taphrina fruits loaded', float(tp_fruits is not None), 1.0)
check('Taphrina fruits t_lethal_max=17.0', tp_fruits['t_lethal_max'], 17.0)
check('Taphrina shoots loaded', float(tp_shoots is not None), 1.0)
tph_rules = [r for r in rules if r['crop']=='Peach' and 'Taphrina' in r['pest'] and 'fruits' in r['pest']]
print(f'  Taphrina (fruits) rules: {len(tph_rules)}')
jul_row = wx_f[(wx_f['date'].dt.month == 7)].iloc[0].copy()
print(f'  July GDD_5b={jul_row["gdd_cum_5b"]:.0f}')
res_jul = score_day(jul_row, tph_rules, 'Taphrina deformans (fruits)', tp_fruits)
print(f'  Taphrina July → {res_jul["risk_class"]} (score={res_jul["score"]:.1f})')
check('Taphrina (fruits) July = Out of season', float(res_jul['risk_class'] == 'Out of season'), 1.0)
# T=22°C → t_lethal_max=17.0, +T_LETHAL_TRANSITION=3 → fully suppressed at 20°C → score=0
res_hot = score_day(
    make_row(temp_avg=22.0, temp_avg_7d=22.0, gdd_cum_5b=200.0, gdd_annual_ref_5b=2200.0),
    tph_rules, 'Taphrina deformans (fruits)', tp_fruits)
print(f'  Taphrina T=22°C → {res_hot["risk_class"]} (score={res_hot["score"]:.1f}) detail={res_hot["detail"]}')
check('Taphrina T=22°C → suppressed (t_lethal_max=17+3=20)', res_hot['score'], 0.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 4. Oidium mangiferae — Mediterranean phenological window ===')
oid_p = pests.get(('Mango','Oidium mangiferae'))
check('Oidium pheno_frac_lo is None (uses default)', float(oid_p['pheno_frac_lo'] is None), 1.0)
check('Oidium pheno_frac_hi is None (uses default)', float(oid_p['pheno_frac_hi'] is None), 1.0)
check('Oidium pheno_t_base=10', oid_p.get('pheno_t_base', oid_p['t_base']), 10)
oid_rules = [r for r in rules if r['crop']=='Mango' and 'Oidium' in r['pest']]
aug_row = wx_f[(wx_f['date'].dt.month == 8)].iloc[0].copy()
print(f'  August GDD_10b={aug_row["gdd_cum_10b"]:.0f}')
res_aug_oid = score_day(aug_row, oid_rules, 'Oidium mangiferae', oid_p)
print(f'  Oidium August → {res_aug_oid["risk_class"]} (score={res_aug_oid["score"]:.1f})')
check('Oidium August Out of season', float(res_aug_oid['risk_class'] == 'Out of season'), 1.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 5. Myzus persicae — heat inhibition (soft lethal ramp) ===')
myz_p = pests.get(('Peach','Myzus persicae'))
check('Myzus t_lethal_max=30', myz_p['t_lethal_max'], 30.0)
myz_rules = [r for r in rules if r['crop']=='Peach' and 'Myzus' in r['pest']]
# T=31: +1C past t_lethal_max → partial suppression (soft ramp)
res_p1 = score_day(
    make_row(temp_avg=31.0, humidity=70.0, humidity_3d=70.0, rain_3d=1.0, rainfall=1.0,
             vpd=0.60, vpd_7d=0.60, gdd_cum_5b=800.0, gdd_annual_ref_5b=2200.0),
    myz_rules, 'Myzus persicae', myz_p)
print(f'  Myzus T=31°C → {res_p1["risk_class"]} score={res_p1["score"]:.1f} detail={res_p1["detail"]}')
check_lt('Myzus T=31 → partially suppressed (score < nominal T=30)', res_p1['score'],
         score_day(make_row(temp_avg=30.0, humidity=70.0, humidity_3d=70.0, rain_3d=1.0, rainfall=1.0,
                            vpd=0.60, vpd_7d=0.60, gdd_cum_5b=800.0, gdd_annual_ref_5b=2200.0),
                   myz_rules, 'Myzus persicae', myz_p)['score'])
# T=33: +3C = fully suppressed (lf=0)
res_hot_myz = score_day(
    make_row(temp_avg=33.0, humidity=70.0, humidity_3d=70.0, rain_3d=1.0, rainfall=1.0,
             vpd=0.60, vpd_7d=0.60, gdd_cum_5b=800.0, gdd_annual_ref_5b=2200.0),
    myz_rules, 'Myzus persicae', myz_p)
print(f'  Myzus T=33°C → {res_hot_myz["risk_class"]} (score={res_hot_myz["score"]:.1f})')
check('Myzus T=33°C → score=0', res_hot_myz['score'], 0.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 6. Plasmopora viticola — daily rain window ===')
pla_p = pests.get(('Vineyard','Plasmopora viticola'))
check('Plasmopora rain_window_days=1', pla_p.get('rain_window_days'), 1)
check('Plasmopora ignore_rain_rule=False', float(not pla_p.get('ignore_rain_rule', False)), 1.0)
pla_rules = [r for r in rules if r['crop']=='Vineyard' and 'Plasmopora' in r['pest_key']]
print(f'  Plasmopora rules count: {len(pla_rules)}')
res_spring_pla = score_day(
    make_row(temp_avg=20.0, temp_avg_7d=20.0, humidity=75.0, humidity_7d=75.0,
             humidity_3d=75.0, rainfall=12.0, rain_3d=8.0,
             gdd_cum_8b=300.0, gdd_annual_ref_8b=1800.0),
    pla_rules, 'Plasmopora viticola', pla_p)
print(f'  Plasmopora spring T=20 RH=75 rain_daily=12mm → {res_spring_pla["risk_class"]} score={res_spring_pla["score"]:.1f}')
check_ge('Plasmopora with adequate daily rain → High', res_spring_pla['score'], RISK_THRESHOLD_HIGH)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 7. Botrytis cinerea — ignore_rain_rule + new wetness table ===')
bot_p = pests.get(('Vineyard','Botrytis cinerea'))
check('Botrytis ignore_rain_rule=True', float(bot_p.get('ignore_rain_rule') is True), 1.0)
bot_rules = [r for r in rules if r['crop']=='Vineyard' and 'Botrytis' in r['pest']]
# RH=82, no rain → must score (ignore_rain_rule)
res_bot_high = score_day(
    make_row(temp_avg=20.0, temp_avg_7d=20.0, humidity=82.0, humidity_7d=82.0, humidity_3d=82.0,
             rainfall=0.0, rain_3d=0.0, wetness_h=16.0, wetness_3d=45.0,
             vpd=0.20, vpd_7d=0.20,
             gdd_cum_0b=800.0, gdd_annual_ref_0b=2000.0),
    bot_rules, 'Botrytis cinerea', bot_p)
print(f'  Botrytis T=20 RH=82 rain=0 → {res_bot_high["risk_class"]} score={res_bot_high["score"]:.1f}')
check_ge('Botrytis RH=82 no rain → at least High', res_bot_high['score'], RISK_THRESHOLD_HIGH)
# RH=95, wh=24h → High
res_bot_crit = score_day(
    make_row(temp_avg=20.0, temp_avg_7d=20.0, humidity=95.0, humidity_7d=95.0, humidity_3d=95.0,
             rainfall=0.0, rain_3d=0.0, wetness_h=24.0, wetness_3d=60.0,
             vpd=0.10, vpd_7d=0.10,
             gdd_cum_0b=800.0, gdd_annual_ref_0b=2000.0),
    bot_rules, 'Botrytis cinerea', bot_p)
print(f'  Botrytis T=20 RH=95 → {res_bot_crit["risk_class"]} score={res_bot_crit["score"]:.1f}')
check_ge('Botrytis RH=95 → High', res_bot_crit['score'], RISK_THRESHOLD_HIGH)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 8. VPD modifier (pathogens only) ===')
ven_p = pests.get(('Apple','Venturia inaequalis'))
ven_rules = [r for r in rules if r['crop']=='Apple' and 'Venturia' in r['pest_key']]
kw_vpd = dict(temp_avg=27.0, temp_avg_7d=27.0, humidity=70.0, humidity_3d=70.0,
              humidity_7d=70.0, rainfall=1.5, rain_3d=4.0, wetness_h=12.0,
              wetness_3d=30.0, gdd_cum_5b=400.0, gdd_annual_ref_5b=2200.0)
r_low  = score_day(make_row(**kw_vpd, vpd=0.10, vpd_7d=0.10), ven_rules, 'Venturia inaequalis', ven_p)
r_mid  = score_day(make_row(**kw_vpd, vpd=0.80, vpd_7d=0.80), ven_rules, 'Venturia inaequalis', ven_p)
r_high = score_day(make_row(**kw_vpd, vpd=2.00, vpd_7d=2.00), ven_rules, 'Venturia inaequalis', ven_p)
print(f'  VPD=0.10→{r_low["score"]:.1f}  VPD=0.80→{r_mid["score"]:.1f}  VPD=2.00→{r_high["score"]:.1f}')
check('Low VPD (0.10) boosts vs neutral (0.80)',
      float(r_low['score'] > r_mid['score']), 1.0)
check('High VPD (2.00) penalises vs neutral (0.80)',
      float(r_high['score'] < r_mid['score']), 1.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 9. No streak references anywhere ===')
import config as cfg
check('STREAK_MIN_FACTOR absent from config', float(not hasattr(cfg, 'STREAK_MIN_FACTOR')), 1.0)
import risk_model as rm_module
import inspect
rm_src = inspect.getsource(rm_module)
check('No streak_hum in risk_model source', float('streak_hum' not in rm_src), 1.0)
check('No min_streak in risk_model source', float('min_streak' not in rm_src), 1.0)
import json
pest_json = json.loads(open(BASE / 'pest.json', encoding='utf-8').read())
min_streak_found = any(
    'min_streak' in pest.get('params', {})
    for crop in pest_json.values()
    for pest in (crop.values() if isinstance(crop, dict) else [])
)
check('No min_streak in pest.json', float(not min_streak_found), 1.0)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 10. End-to-end run ===')
results = run_model(rules, pests, wx)
check('No legacy Grape in crop column', float('Grape' not in results.crop.unique()), 1.0)
check('Vineyard present in crop column', float('Vineyard' in results.crop.unique()), 1.0)
check('No NaN risk_score', float(results['risk_score'].isna().sum()), 0)
check('VPD column present', float('vpd' in results.columns), 1.0)
check_ge('Total records >= 40000', len(results), 40000)
print(f'  Total records: {len(results)}')

print()
print('  Risk distribution:')
for cls, cnt in results['risk_class'].value_counts().items():
    print(f'    {cls}: {cnt}')

grape_res = results[results['crop'] == 'Vineyard']
print(f'\n  Vineyard records: {len(grape_res)}')

# Taphrina fruits: no summer High
peach_taf = results[(results['crop']=='Peach') &
                    (results['pest'].str.contains('Taphrina.*fruits', regex=True, na=False))]
summer_taf = peach_taf[peach_taf['date'].dt.month.isin([6,7,8,9])]
print(f'  Taphrina (fruits) summer records: {len(summer_taf)}')
summer_high = summer_taf[summer_taf['risk_class'] == 'High']
print(f'  Taphrina (fruits) summer High: {len(summer_high)} (should be 0)')
check('Taphrina no summer High', float(len(summer_high) == 0), 1.0)

# Erwinia: no July High
pear_erw = results[(results['crop']=='Pear') & results['pest'].str.contains('Erwinia', na=False)]
jul_erw = pear_erw[(pear_erw['date'].dt.month == 7) & (pear_erw['risk_class'] == 'High')]
print(f'  Erwinia July High: {len(jul_erw)} (should be 0)')
check('Erwinia no July High', float(len(jul_erw) == 0), 1.0)

# Botrytis: has some High days in end-to-end
bot_res = results[(results['crop']=='Vineyard') & results['pest'].str.contains('Botrytis', na=False)]
bot_high = bot_res[bot_res['risk_class'] == 'High']
print(f'  Botrytis High days: {len(bot_high)}')
check_ge('Botrytis has at least some High days in full run', len(bot_high), 1)

# ══════════════════════════════════════════════════════════════════════════════
print()
print('=== 11. Structural fixes, update 2026-12 ===')
import risk_model as rm
from risk_model import _parse_rainfall_range
# C4 rainfall parser
check('C4 "<3 mm" is a maximum', _parse_rainfall_range('<3 mm')[:2], (0.0, 3.0))
check('C4 "15-25 mm" is a range', _parse_rainfall_range('15-25 mm')[:2], (15.0, 25.0))
check('C4 "5 mm" is a minimum', float(_parse_rainfall_range('5 mm')[0] == 5.0 and _parse_rainfall_range('5 mm')[1] is None), 1.0)
check('C4 unknown text is reported', float(_parse_rainfall_range('abc')[2] is False), 1.0)
check('C4 no rule left with an odd rainfall cell', float(sum(r['rain_max'] is not None for r in rules)), 0)
# C3 rainfall membership saturates
check('C3 membership at the minimum', membership_rainfall(5.0, 5.0), 1.0)
check('C3 membership at 10x the minimum stays 1', membership_rainfall(50.0, 5.0), 1.0)
check('C3 membership below 0.4x is 0', membership_rainfall(1.9, 5.0), 0.0)
check('C4 membership above a maximum falls to 0', membership_rainfall(10.0, 0.0, 5.0), 0.0)
# D1 phenological margin never below GDD 0
check('D1 window [60,1600] closed at GDD 0', membership_phenology(0.0, 60.0, 1600.0), 0.0)
# (update 2026-12, logic review: with PHENO_MARGIN_BOUNDARY_FRAC the lower soft edge of [60,1600] is 50 GDD, from 10 to 60)
check('D1 window [60,1600] open at 40% at GDD 30', membership_phenology(30.0, 60.0, 1600.0), 0.4, tol=1e-6)
check('D1 window starting at 0 open at GDD 0', membership_phenology(0.0, 0.0, 500.0), 1.0)
check('D1 upper margin unchanged', membership_phenology(1692.4, 60.0, 1600.0), 0.5, tol=1e-3)
# C1/C2 residual rule: one High rule at low activation no longer returns 100
_one = [dict(crop='X', pest='X', pest_key='X', hum_lo=80.0, hum_hi=100.0, temp_lo=15.0, temp_hi=25.0,
             rain_min=0.0, rain_max=None, risk='High', risk_score=100)]
_par = dict(t_base=10.0, pheno_lo=None, pheno_hi=None, pheno_frac_lo=None, pheno_frac_hi=None)
_kw = dict(temp_avg=20.0, temp_avg_7d=20.0, rainfall=0.0, rain_3d=0.0, vpd=0.8, vpd_7d=0.8)
r_weak = score_day(make_row(humidity=75.5, humidity_3d=75.5, **_kw), _one, 'X', _par)   # was 77.6 with a 3-point transition; 75.5 with the 5-point minimum
r_full = score_day(make_row(humidity=90.0, humidity_3d=90.0, **_kw), _one, 'X', _par)
r_none = score_day(make_row(humidity=50.0, humidity_3d=50.0, **_kw), _one, 'X', _par)
print(f'  one High rule: RH=75.5 -> {r_weak["score"]}, RH=90 -> {r_full["score"]}, RH=50 -> {r_none["score"]}')
check_lt('C1 weak activation gives a low score', r_weak['score'], RISK_THRESHOLD_MODERATE)
check('C1 full activation gives the full score', r_full['score'], 100.0)
check('C1 no active rule gives the residual Low score', r_none['score'], 10.0)
# continuity: no jump larger than 40 points for 1 point of RH on this single rule
_sc = [score_day(make_row(humidity=float(h), humidity_3d=float(h), **_kw), _one, 'X', _par)['score'] for h in range(60, 101)]
check_lt('C1 largest jump per 1% RH on a single rule < 40', max(abs(a - b) for a, b in zip(_sc, _sc[1:])), 40.0)
# B2 missing weather values
import pandas as pd
_w = wx.iloc[:40].copy()
_w.loc[_w.index[10], 'humidity'] = np.nan
_w.loc[_w.index[20], 'temp_max'] = np.nan
_f = compute_features(_w)
check('B2 missing humidity is not read as 0', float(_f['humidity'].iloc[10] > 20.0), 1.0)
check('B2 missing humidity = mean of neighbours', _f['humidity'].iloc[10], (_w['humidity'].iloc[9] + _w['humidity'].iloc[11]) / 2.0)
check('B2 two days flagged', float(_f['meteo_imputed'].sum()), 2)
check('B2 flag column in the results', float('meteo_imputed' in results.columns), 1.0)
# data coherence: no rule asks for rain where pest.json disables rain (C5)
_bad = sorted({(r['crop'], r['pest_key']) for r in rules
               if r['rain_min'] > 0 and pests.get((r['crop'], r['pest_key']), {}).get('ignore_rain_rule')})
print(f'  entries with rainfall thresholds disabled by ignore_rain_rule: {_bad}')
check('C5 no rainfall threshold disabled by ignore_rain_rule', float(len(_bad)), 0)
# absolute phenological margin (pheno_margin_gdd)
check('Absolute margin: half open 125 GDD before the window', membership_phenology(1275.0, 1400.0, 8000.0, 250.0), 0.5)
check('Absolute margin: closed 250 GDD before the window', membership_phenology(1150.0, 1400.0, 8000.0, 250.0), 0.0)
check('Absolute margin absent: proportional margin as before', membership_phenology(1692.4, 60.0, 1600.0, None), 0.5, tol=1e-3)
_mo = pests.get(('Olive', 'Bactrocera oleae'))
check('Olive fly uses the absolute margin (260 in sine degree-days, 250 with the mean method)', _mo.get('pheno_margin_gdd'), 260)
_nokey = sorted({(r['crop'], r['pest_key']) for r in rules if (r['crop'], r['pest_key']) not in pests})
check('Every rule has its own pest.json entry', float(len(_nokey)), 0)

# ── Logic review (update 2026-12): aggregation, transitions, window margin, optional strict Mamdani ──
import risk_model as _rm
from risk_model import membership_humidity
def _r(risk, score, hlo=80.0, hhi=100.0, tlo=15.0, thi=25.0):
    return dict(crop='X', pest='X', pest_key='X', hum_lo=hlo, hum_hi=hhi, temp_lo=tlo, temp_hi=thi, rain_min=0.0, rain_max=None, risk=risk, risk_score=score)
_twin = [_r('High', 100), _r('High', 100), _r('Moderate', 50)]
_row = make_row(humidity=90.0, humidity_3d=90.0, **_kw)
_vpd_off = dict(_par)
_s_max = _rm.score_day(_row, _twin, 'X', _par)['score']
_rm.FUZZY_AGGREGATION = 'sum'; _s_sum = _rm.score_day(_row, _twin, 'X', _par)['score']; _rm.FUZZY_AGGREGATION = 'max'
print(f'  twin High rules + one Moderate: max -> {_s_max}, sum -> {_s_sum}')
check_lt('Aggregation max: a duplicated rule does not count twice', _s_max, _s_sum)
check('Humidity transition at least 5 points: RH 77.5 against ">80" is 0.5', membership_humidity(77.5, 80.0, 100.0), 0.5, tol=1e-6)
check('Window margin: [400,2100] half open 50 GDD before the start', membership_phenology(350.0, 400.0, 2100.0), 0.5, tol=1e-6)
check('Window margin: [400,2100] closed 100 GDD before the start', membership_phenology(300.0, 400.0, 2100.0), 0.0)
check('Window margin: upper edge of [400,2100] unchanged (12% of the width)', membership_phenology(2202.0, 400.0, 2100.0), 0.5, tol=1e-6)
_rm.FUZZY_DEFUZZ = 'centroid'
_c_full = _rm.score_day(_row, [_r('High', 100)], 'X', _par)['score']; _c_none = _rm.score_day(make_row(humidity=50.0, humidity_3d=50.0, **_kw), [_r('High', 100)], 'X', _par)['score']
_rm.FUZZY_DEFUZZ = 'wavg'
_w_full = _rm.score_day(_row, [_r('High', 100)], 'X', _par)['score']
print(f'  strict Mamdani option: full High -> {_c_full} (weighted average {_w_full}), no rule -> {_c_none}')
check('Strict Mamdani option: full activation gives the same score as the default', _c_full, _w_full, tol=0.6)
check('Strict Mamdani option: no active rule gives the residual Low', _c_none, 10.0, tol=0.6)
_mosca_high = [r for r in rules if r['crop'] == 'Olive' and r['pest_key'] == 'Bactrocera oleae' and r['risk'] == 'High']
check('Olive fly: one High rule, up to 28 C (decision of 11/12/2026)', (float(len(_mosca_high)), _mosca_high[0]['temp_hi']), (1.0, 28.0))
check('Mango powdery mildew is scored as a pathogen', float(any(k in 'Oidium mangiferae' for k in _rm._PATHOGEN_KEYWORDS)), 1.0)
# ── Insect generation model (update 2026-12) ──
from risk_model import _dd_sine, score_generation
check('Sine degree-days: day between the thresholds = mean - threshold', _dd_sine(12.0, 24.0, 10.0, 31.1), 8.0, tol=1e-9)
check('Sine degree-days: day above the upper threshold = distance between thresholds', _dd_sine(32.0, 38.0, 10.0, 31.1), 21.1, tol=1e-9)
_g = pests[('Apple', 'Cydia pomonella')]['generation_model']
check('Codling moth carries the generation model (2 calibrated + 1 extrapolated generation)', float(_g is not None and len(_g['larvae']) == 3 and _g['larvae'][2].get('extrapolated') is True), 1.0)
_l1, _l2, _l3 = _g['larvae']
def _gen_class(dd): 
    _x = score_generation({'gdd_sine_10.0_31.1': dd}, _g); return None if _x is None else _x['risk_class']
check('Generation model: before the first flight -> Out of season', float(_gen_class(20.0) == 'Out of season'), 1.0)
check('Generation model: start of larval emergence -> High', float(_gen_class(_l1['centre'] - _l1['spread']) == 'High'), 1.0)
check('Generation model: emergence going on -> Moderate', float(_gen_class(_l1['centre'] + _l1['spread']) == 'Moderate'), 1.0)
check('Generation model: between generations -> Low', float(_gen_class((_l1['centre'] + 3 * _l1['spread'] + _l2['centre'] - 3 * _l2['spread']) / 2) == 'Low'), 1.0)
check('Generation model: codling moth, after the third generation -> Low (end of season)', float(_gen_class(_l3['centre'] + 4 * _l3['spread']) == 'Low'), 1.0)
_ga = pests[('Apricot', 'Anarsia lineatella')]['generation_model']
check('Generation model: peach twig borer, after the third generation -> weather rules', float(score_generation({'gdd_sine_10.0_31.1': _ga['larvae'][2]['centre'] + 4 * _ga['larvae'][2]['spread']}, _ga) is None), 1.0)
check('Generation model: stalled development -> Low', float(score_generation({'gdd_sine_10.0_31.1': _l1['centre'] - _l1['spread'], 'gdd_sine_10.0_31.1_7d': 2.0}, _g)['risk_class'] == 'Low'), 1.0)
check('Generation model: entries without the block are untouched', float(pests[('Olive', 'Bactrocera oleae')].get('generation_model') is None), 1.0)
_feat = wx_f
check('Generation model: degree-day columns in the features', float(all(c in _feat.columns for c in ('gdd_sine_10.0_31.1', 'gdd_sine_7.2_32.2'))), 1.0)
check('Brown rot: High needs 10 h of estimated wetness (6 entries)', float(sum(1 for (c, k), e in pests.items() if k == 'Monilia spp' and e.get('min_wetness_hours_critical') == 10.0)), 6.0)
_psa = pests[('Kiwi', 'Pseudomonas syringae pv. actinidiae')]
check('Kiwi PSA: no phenological window (whole year)', float(_psa.get('pheno_lo') == 0 and _psa.get('pheno_hi') >= 9000), 1.0)

check('Black rot: High needs 9 h of estimated wetness', float(pests[('Vineyard', 'Guignardia bidwelli')].get('min_wetness_hours_critical') == 9.0), 1.0)
check('Olive cercospora: High needs 12 h of estimated wetness', float(pests[('Olive', 'Pseudocercospora cladosporioides')].get('min_wetness_hours_critical') == 12.0), 1.0)
_br = [r for r in rules if r['crop'] == 'Vineyard' and r['pest_key'] == 'Guignardia bidwelli' and r['risk'] == 'High'][0]
check('Black rot: High band 15-29 C', float((_br['temp_lo'], _br['temp_hi']) == (15.0, 29.0)), 1.0)
_pg = pests[('Olive', 'Prays oleae')].get('generation_model')
check('Olive moth: generation model from literature (2 generations)', float(bool(_pg) and _pg['thresholds'] == [10.85, 30.0] and len(_pg['larvae']) == 2), 1.0)
check('Olive moth: degree-day column in the features', float('gdd_sine_10.85_30.0' in _feat.columns), 1.0)
check('Olive moth: start of egg laying on fruits -> High', float(score_generation({'gdd_sine_10.85_30.0': 600.0, 'gdd_sine_10.85_30.0_7d': 60.0}, _pg)['risk_class'] == 'High'), 1.0)
check('Olive moth: before the first eggs -> Low (no first-flight curve)', float(score_generation({'gdd_sine_10.85_30.0': 300.0, 'gdd_sine_10.85_30.0_7d': 60.0}, _pg)['risk_class'] == 'Low'), 1.0)

_pj = json.load(open(BASE / 'pest.json', encoding='utf-8'))
check('Monitoring notice on five entries (four multivoltine insects and the cherry fruit fly)', float(sum(1 for c in _pj for e in _pj[c].values() if e.get('monitoring_required') is True)), 5.0)
check('Brown marmorated stink bug removed (hazelnut, kiwi)', float(sum(1 for c in _pj for k in _pj[c] if 'Halyomorpha' in k)), 0.0)
_ag = [r for r in rules if r['crop'] == 'Pistachio' and r['pest_key'] == 'Agonoscena pistaciae' and r['risk'] == 'High'][0]
check('Pistachio psylla: High band 20-30 C', float((_ag['temp_lo'], _ag['temp_hi']) == (20.0, 30.0)), 1.0)

from risk_model import persistent_alert, run_model
check('Persistent alert: 21 High days of 30 -> True on day 30', float(persistent_alert(['High'] * 21 + ['Low'] * 9)[-1]), 1.0)
check('Persistent alert: 20 High days of 30 -> False', float(any(persistent_alert(['High'] * 20 + ['Low'] * 10))), 0.0)
_rm = run_model(rules, pests, wx.head(60).copy(), filter_crop='Olive')
check('run_model: column persistent_alert present', float('persistent_alert' in _rm.columns and _rm['persistent_alert'].dtype == bool), 1.0)
_kn = [r for r in rules if r['crop'] == 'Olive' and r['pest_key'] == 'Pseudomonas savastanoi' and r['risk'] == 'High'][0]
check('Olive knot: High at 5-25 C with 5 mm of rain', float((_kn['temp_lo'], _kn['temp_hi'], _kn['rain_min']) == (5.0, 25.0, 5.0)), 1.0)
_co = [r for r in rules if r['crop'] == 'Pomegranate' and r['pest_key'] == 'Coniella granati' and r['risk'] == 'High'][0]
check('Coniella: High needs a rain event (1 mm), RH > 60%', float((_co['rain_min'], _co['hum_lo']) == (1.0, 60.0) and not pests[('Pomegranate', 'Coniella granati')].get('ignore_rain_rule')), 1.0)
check('Leaf curl on fruits: wetness gate 20 h', float(pests[('Peach', 'Taphrina deformans (fruits)')].get('min_wetness_hours_critical') == 20.0), 1.0)

_cg = pests[('Vineyard', 'Cryptoblabes gnidiella')]['generation_model']
check('Honeydew moth: degree-days by daily mean, as in the source', float(_cg.get('dd_method') == 'mean' and 'gdd_mean_12.0' in _feat.columns), 1.0)
check('Honeydew moth: the model reads the daily-mean column', float(score_generation({'gdd_mean_12.0': 260.0, 'gdd_mean_12.0_7d': 60.0, 'gdd_sine_12.0_99.0': 900.0}, _cg)['risk_class'] == 'High'), 1.0)

_ph = [r for r in rules if r['crop'] == 'Vineyard' and r['pest_key'] == 'Phomopsis viticola' and r['risk'] == 'High'][0]
check('Phomopsis: High band 15-20 C', float((_ph['temp_lo'], _ph['temp_hi']) == (15.0, 20.0)), 1.0)
_sk = [r for r in rules if r['crop'] == 'Kiwi' and r['pest_key'] == 'Sclerotinia sclerotiorum' and r['risk'] == 'High'][0]
check('Sclerotinia of kiwifruit: High band 15-27 C', float((_sk['temp_lo'], _sk['temp_hi']) == (15.0, 27.0)), 1.0)
check('Grey mould: wetness gate 12 h on vine, kiwi and pomegranate', float(sum(1 for c in ('Vineyard', 'Kiwi', 'Pomegranate') if pests[(c, 'Botrytis cinerea')].get('min_wetness_hours_critical') == 12.0)), 3.0)
_dm = [r for r in rules if r['crop'] == 'Vineyard' and r['pest_key'].startswith('Plasmop') and r['risk'] == 'High'][0]
check('Downy mildew: High band 10-25 C', float((_dm['temp_lo'], _dm['temp_hi']) == (10.0, 25.0)), 1.0)
_pw = [r for r in rules if r['crop'] == 'Vineyard' and r['pest_key'].startswith('Uncinula') and r['risk'] == 'High'][0]
check('Powdery mildew of grapevine: humidity band 40-90%', float((_pw['hum_lo'], _pw['hum_hi']) == (40.0, 90.0)), 1.0)
_cf = pests[('Cherry', 'Rhagoletis cerasi')]
check('Cherry fruit fly: window 600-1450 degree-days from 1 January', float((_cf['pheno_lo'], _cf['pheno_hi']) == (600, 1450)), 1.0)
check('Degree-days of the windows always counted from the start of the season (no per-entry start month)', float(sum(1 for c in _pj for e in _pj[c].values() if isinstance(e, dict) and 'gdd_start_month' in e) + sum(1 for c in _feat.columns if '_m3' in c)), 0.0)
_rc = run_model(rules, pests, wx.copy(), filter_crop='Cherry')
_rc = _rc[_rc['pest'].str.contains('Rhagoletis')]
check('Cherry fruit fly: out of season in March', float((_rc.loc[pd.to_datetime(_rc['date']).dt.month == 3, 'risk_class'] == 'Out of season').all()), 1.0)
check('Coffee leaf rust: High needs 12 h of estimated wetness', float(pests[('Coffee', 'Hemileia vastatrix')].get('min_wetness_hours_critical') == 12), 1.0)
check('run_model: column optimal_conditions present, true only on High days', float('optimal_conditions' in _rc.columns and bool((_rc.loc[_rc['optimal_conditions'], 'risk_class'] == 'High').all())), 1.0)
check('pest.json: no key left that the engine does not read (version 2.0 leftovers)', float(sum(1 for c in _pj for e in _pj[c].values() if isinstance(e, dict) for k in e if k.startswith('gdd_first') or k in ('min_free_water_hours', 'goidanich_rule', 'two_fifteens_rule'))), 0.0)


print()
print(f'TOTAL: {passed} passed, {failed} failed')
if failed == 0:
    print('[ALL TESTS PASSED]')
else:
    print(f'[{failed} TESTS FAILED]')
