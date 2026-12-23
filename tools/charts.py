"""Line charts for the case notebooks: one y-axis, thin lines, each series named at its end."""

from __future__ import annotations

import matplotlib.pyplot as plt
from matplotlib import transforms
import pandas as pd

COLORS = ["#257de0", "#f47230", "#00b894"]
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def lines(arms: dict[str, pd.DataFrame], column: str, title: str, ylabel: str, ax=None):
    """One line per arm over `minutes`, labelled at its last point."""
    if ax is None:
        _, ax = plt.subplots(figsize=(8, 4))
    ends = []
    for (name, df), color in zip(arms.items(), COLORS):
        ax.plot(df["minutes"], df[column], color=color, linewidth=2, marker="o", markersize=4)
        ends.append((df[column].iloc[-1], df["minutes"].iloc[-1], name))
    ax.set_title(title, loc="left", color=TEXT, fontsize=11)
    ax.set_xlabel("minutes since the first histogram", color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.grid(axis="y", color=GRID)
    ax.spines[["top", "right"]].set_visible(False)
    ax.spines[["left", "bottom"]].set_color(GRID)
    ax.tick_params(colors=MUTED)
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}")
    ax.set_ylim(bottom=0)
    ax.margins(x=0.02)
    # lines that end together get labels 7% of the axis apart
    gap = 0.07 * (ax.get_ylim()[1] - ax.get_ylim()[0])
    placed = []
    pad = transforms.offset_copy(ax.transData, fig=ax.figure, x=8, units="points")
    for y, x, name in sorted(ends):
        label_y = max(y, placed[-1] + gap) if placed else y
        placed.append(label_y)
        ax.text(x, label_y, f"{name}  {y:,.0f}", transform=pad, va="center", color=TEXT, fontsize=9)
    plt.subplots_adjust(right=0.75)
    return ax
