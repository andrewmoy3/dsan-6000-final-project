"""Static EDA figures (PNG) from the gold CSVs, for the progress report and PDF."""
import os
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
O, IMG = os.path.join(ROOT, "outputs"), os.path.join(ROOT, "images")
os.makedirs(IMG, exist_ok=True)
GROUPS = ["Single adult", "Family with children", "Young adult"]
COLORS = dict(zip(GROUPS, ["#2a6fbb", "#d9822b", "#3a9e6f"]))
plt.rcParams.update({"figure.dpi": 150, "axes.spines.top": False,
                     "axes.spines.right": False, "font.size": 9})

daily = pd.read_csv(os.path.join(O, "daily_by_group.csv"), parse_dates=["date"])
LAST_INTAKE = pd.Timestamp("2026-11-11")
WARMUP_END = daily["date"].min() + pd.DateOffset(days=7)


def shade_edges(ax):
    ax.axvspan(daily["date"].min(), WARMUP_END, color="0.9", lw=0)
    ax.axvspan(LAST_INTAKE, daily["date"].max(), color="0.9", lw=0)


# Fig 1: modeled nightly census by group
fig, ax = plt.subplots(figsize=(7.5, 3.2))
for g in GROUPS:
    d = daily[daily.household_type == g]
    ax.plot(d.date, d.census_persons, color=COLORS[g], lw=1, label=g)
shade_edges(ax)
ax.set_ylabel("People in shelter (modeled)")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.12))
fig.tight_layout(); fig.savefig(os.path.join(IMG, "fig-census.png")); plt.close(fig)

# Fig 2: daily intakes (persons) with 7-day rolling mean
fig, ax = plt.subplots(figsize=(7.5, 3.2))
for g in GROUPS:
    d = daily[(daily.household_type == g) & (daily.date <= LAST_INTAKE)]
    ax.plot(d.date, d.intake_persons, color=COLORS[g], lw=0.5, alpha=0.35)
    ax.plot(d.date, d.intake_persons.rolling(7, center=True).mean(),
            color=COLORS[g], lw=1.6, label=g)
ax.set_ylabel("People entering per day")
ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.12))
fig.tight_layout(); fig.savefig(os.path.join(IMG, "fig-intakes.png")); plt.close(fig)

# Fig 3: day-of-week profile of intakes
dow = pd.read_csv(os.path.join(O, "dow_by_group.csv"))
order = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
piv = dow.pivot(index="dow", columns="household_type", values="avg_intake_persons").loc[order, GROUPS]
ax = piv.plot.bar(figsize=(7.5, 3), color=[COLORS[g] for g in GROUPS], width=0.8, rot=0)
ax.set_xlabel(""); ax.set_ylabel("Avg. people entering per day")
ax.legend(frameon=False, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.15))
plt.tight_layout(); plt.savefig(os.path.join(IMG, "fig-dow.png")); plt.close()

# Fig 4: intake mix panels
fig, axes = plt.subplots(1, 2, figsize=(7.5, 3.4))
for ax, col, title in [(axes[0], "prior_living_situation_reported", "Prior living situation"),
                       (axes[1], "employment_status_reported", "Employment status")]:
    m = pd.read_csv(os.path.join(O, f"mix_{col}.csv"))
    p = m.pivot(index=col, columns="household_type", values="count").fillna(0)[GROUPS]
    p = p.loc[p.sum(axis=1).sort_values().index]
    p.plot.barh(stacked=True, ax=ax, color=[COLORS[g] for g in GROUPS], legend=False, width=0.75)
    ax.set_title(title, fontsize=9); ax.set_ylabel(""); ax.set_xlabel("Intakes")
fig.legend(GROUPS, frameon=False, ncol=3, loc="upper center")
fig.tight_layout(rect=(0, 0, 1, 0.92)); fig.savefig(os.path.join(IMG, "fig-mix.png")); plt.close(fig)

# Fig 5: age distribution by group
age = pd.read_csv(os.path.join(O, "age_by_group.csv"))
fig, ax = plt.subplots(figsize=(7.5, 2.8))
for g in GROUPS:
    a = age[age.household_type == g].sort_values("age")
    ax.bar(a.age, a["count"], color=COLORS[g], alpha=0.75, label=g, width=1)
ax.set_xlabel("Age of primary client"); ax.set_ylabel("Intakes")
ax.legend(frameon=False)
fig.tight_layout(); fig.savefig(os.path.join(IMG, "fig-age.png")); plt.close(fig)
print("figures:", sorted(f for f in os.listdir(IMG) if f.startswith("fig-")))
