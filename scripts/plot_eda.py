"""Render EDA figures from committed aggregate evidence; no cloud access required."""
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'artifacts/final_evidence/analytics'
OUT = ROOT / 'docs/figures'
OUT.mkdir(parents=True, exist_ok=True)
BLUE, TEAL, ORANGE, INK = '#3564a3', '#138577', '#d96a3b', '#192b40'
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 11,
    'axes.spines.top': False, 'axes.spines.right': False,
    'axes.labelcolor': INK, 'text.color': INK, 'axes.titleweight': 'bold',
    'axes.titlesize': 13, 'figure.facecolor': 'white', 'savefig.facecolor': 'white'})

def save(fig, name, title, scope):
    fig.suptitle(title, x=.06, ha='left', fontsize=19, fontweight='bold')
    fig.text(.06, .025, scope, fontsize=9, color='#536375')
    fig.subplots_adjust(left=.08, right=.96, bottom=.17, top=.82, wspace=.35)
    fig.savefig(OUT / name, dpi=170)
    plt.close(fig)

def dates(ax):
    ax.xaxis.set_major_locator(mdates.DayLocator(interval=5))
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %d'))
    ax.grid(axis='y', alpha=.18)

daily = pd.read_csv(DATA / 'daily_drift.csv', parse_dates=['day'])
assert len(daily) == 24 and daily.impressions.sum() == 4373472329
assert daily.clicks.sum() == 144639106
rho = daily.impressions.corr(daily.sample_ctr)
fig, ax = plt.subplots(1, 2, figsize=(13, 5))
ax[0].bar(daily.day, daily.impressions / 1e6, color=BLUE, width=.75)
ax[0].set(ylabel='Impressions (millions)', title='Daily exposure volume')
dates(ax[0])
ax[1].plot(daily.day, daily.sample_ctr * 100, color=TEAL, marker='o', ms=4, label='Observed daily CTR')
ax[1].plot(daily.day, daily.prior_7_day_sample_ctr * 100, color=ORANGE, linestyle='--', label='Weighted prior 7 days')
ax[1].set(ylabel='Released-data click rate (%)', title='CTR changes over time')
dates(ax[1]); ax[1].legend(frameon=False, fontsize=9)
save(fig, 'daily_volume_ctr.png', 'Traffic volume and click rate vary by date',
     f'Full input: 24 dates, 4.373B impressions. Daily volume / CTR correlation: {rho:.3f}; association, not causation. Dates: 2015.')

missing = pd.read_csv(DATA / 'missingness.csv')
md = pd.read_csv(DATA / 'missingness_drift.csv', parse_dates=['day'])
assert len(missing) == 39 and len(md) == 39 * 24
def short(x):
    return x.replace('integer_feature_', 'I').replace('categorical_feature_', 'C')
top = missing.sort_values(['missing_rate', 'column'], ascending=[False, True]).head(12).iloc[::-1]
fig, ax = plt.subplots(1, 2, figsize=(13, 6))
bars = ax[0].barh(top.column.map(short), top.missing_rate * 100, color=BLUE)
ax[0].bar_label(bars, fmt='%.1f%%', padding=4, fontsize=9)
ax[0].set(xlim=(0, 49), xlabel='Missing records (%)', title='Twelve highest missing rates')
for col, color, style in [('integer_feature_5', TEAL, '-'), ('integer_feature_11', ORANGE, '--')]:
    d = md[md.column == col].sort_values('day')
    ax[1].plot(d.day, d.missing_rate * 100, color=color, linestyle=style, label=short(col))
ax[1].set(ylabel='Missing records (%)', title='I5 / I11: equal marginal rates')
ax[1].legend(frameon=False); dates(ax[1])
save(fig, 'missingness.png', 'Missingness is substantial and changes over time',
     'Full-input counts across all 39 predictors. Overlapping I5 / I11 rates do not establish row-level co-missingness.')

numeric = pd.read_csv(DATA / 'numeric_profile.csv')
assert len(numeric) == 13
fig, ax = plt.subplots(figsize=(13, 6))
y = np.arange(len(numeric))
ax.hlines(y, numeric.full_min, numeric.full_max, color='#c4cfdb', linewidth=2, label='Full-input min to max')
for col, color, marker, label in [('sample_p50', BLUE, 'o', 'Sample median'),
    ('sample_p95', TEAL, 'D', 'Sample p95'), ('full_max', ORANGE, '|', 'Full-input max')]:
    ax.scatter(numeric[col], y, color=color, marker=marker, s=65, zorder=3, label=label)
ax.set_yticks(y, numeric.feature.map(short)); ax.invert_yaxis()
ax.set_xscale('symlog', linthresh=1)
ax.set(xlabel='Recorded value (symmetric log scale; linear between -1 and 1)', xlim=(-1.5, numeric.full_max.max()*2))
ax.grid(axis='x', alpha=.18)
ax.legend(frameon=False, loc='upper left', bbox_to_anchor=(0, 1.09), ncol=3, fontsize=9)
save(fig, 'numeric_tails.png', 'Numeric ranges extend far beyond typical values',
     'Medians / p95: 4,366,393-row Bernoulli sample, Spark rank error 0.01. Min / max: full input. Extremes are not verified errors.')

con = pd.read_csv(DATA / 'feature_concentration.csv')
lift = pd.read_csv(DATA / 'pooled_feature_lift.csv')
leaders = con[con.volume_rank == 1].sort_values('feature', key=lambda s:s.str.extract(r'(\d+)$')[0].astype(int))
fig, ax = plt.subplots(1, 2, figsize=(13, 5))
bars = ax[0].bar(leaders.feature.map(short), leaders.traffic_share * 100, color=[BLUE, TEAL, ORANGE])
ax[0].bar_label(bars, fmt='%.1f%%', padding=4)
ax[0].set(ylim=(0,100), ylabel='Share of impressions (%)', title='Traffic share of the largest value')
c6 = lift[lift.feature == 'categorical_feature_6'].sort_values('impressions', ascending=False)
labels = c6.value_key.map(json.loads)
bars = ax[1].bar(labels, c6.sample_ctr * 100, color=TEAL)
ax[1].bar_label(bars, fmt='%.2f%%', padding=4)
ax[1].axhline(daily.clicks.sum() / daily.impressions.sum() * 100, color=ORANGE, linestyle='--', label='Overall released-data CTR')
ax[1].set(ylabel='Released-data CTR (%)', title='C6 high-volume values: different click rates', ylim=(0,4.3))
ax[1].legend(frameon=False, fontsize=9, loc='lower right')
save(fig, 'category_structure.png', 'Anonymous categories still contain useful structure',
     'Full-input aggregates. Right: values meeting the pooled-lift query volume threshold; hashes have no disclosed business meaning.')

drift = pd.read_csv(DATA / 'feature_distribution_drift.csv', parse_dates=['day'])
fig, ax = plt.subplots(figsize=(13, 5))
for feature, color in [('categorical_feature_6', BLUE), ('categorical_feature_9', ORANGE), ('categorical_feature_13', TEAL)]:
    d = drift[drift.feature == feature].sort_values('day')
    ax.plot(d.day, d.total_variation_distance, label=short(feature), color=color, marker='o', ms=4)
ax.axvspan(pd.Timestamp('2015-03-08'), pd.Timestamp('2015-03-10')+pd.Timedelta(hours=12), color=ORANGE, alpha=.08, label='Model test dates')
ax.set(ylabel='Adjacent-date total variation distance', title='C9 peaks at 0.16037 on March 10')
dates(ax); ax.legend(frameon=False, ncol=4, fontsize=10)
save(fig, 'category_drift.png', 'Category mix shifts during the test period',
     'Full-input distributions for C6 / C9 / C13; TVD = 0.5 x sum of absolute share changes. First date has no predecessor.')
print(f'Rendered 5 figures to {OUT}; all source-total and shape checks passed.')
