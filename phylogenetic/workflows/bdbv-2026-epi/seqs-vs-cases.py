import marimo

__generated_with = "0.24.0"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path
    import marimo as mo
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import numpy as np
    import pandas as pd

    return Path, mdates, mo, np, pd, plt


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Instructions

    * Ensure the INRB repo is up-to-date
    * Run `collect-cases.py` to update case data (`cases.tsv`)
    * Run ingest & phylo workflows
    """)
    return


@app.cell
def _(Path):
    here = Path(__file__).parent if "__file__" in globals() else Path.cwd()
    CASES_TSV = here / "../bdbv-2026-epi/data/cases.tsv"
    SEQUENCES_METADATA_TSV = here / "../../results/bdbv/metadata.tsv"
    COLORS_TSV = here / "../../results/bdbv/drc-uganda-2026/colors.tsv"
    return CASES_TSV, COLORS_TSV, SEQUENCES_METADATA_TSV


@app.cell
def _(CASES_TSV, COLORS_TSV, SEQUENCES_METADATA_TSV, pd):
    # --- Load both datasets once; cumulative series are derived per panel ---
    # Genomes: `date_submitted` (YYYY-MM-DD) is the submission date; `location`
    # holds the health zone (NB: the `division` column holds the province, e.g.
    # Ituri -- the health-zone names live in `location`).
    # Cases: a per-health-zone (`nom`) cumulative confirmed count per date.
    genomes = pd.read_csv(
        SEQUENCES_METADATA_TSV,
        sep="\t",
        usecols=["date_submitted", "date", "country", "division", "location"],
        dtype=str,
    )
    # The cases data is DRC-only, so restrict genomes to DRC to match.
    genomes = genomes[genomes["country"] == "Democratic Republic of the Congo"]
    genomes["date_submitted"] = pd.to_datetime(
        genomes["date_submitted"], format="%Y-%m-%d", errors="coerce"
    )
    genomes["date"] = pd.to_datetime(
        genomes["date"], format="%Y-%m-%d", errors="coerce"
    )
    genomes = genomes.dropna(subset=["date_submitted"])
    # This analysis is of the 2026 outbreak, so drop genomes whose sample date
    # isn't in 2026 (this also drops genomes with an unparseable sample date).
    genomes = genomes[genomes["date"].dt.year == 2026]

    cases = pd.read_csv(
        CASES_TSV,
        sep="\t",
        usecols=["nom", "province", "date", "cumulative_confirmed_cases"],
    )
    cases["date"] = pd.to_datetime(
        cases["date"], format="%Y-%m-%d", errors="coerce"
    )
    cases["cumulative_confirmed_cases"] = pd.to_numeric(
        cases["cumulative_confirmed_cases"], errors="coerce"
    )
    cases = cases.dropna(subset=["date"])  # drop rows with an unparseable date

    # Total confirmed cases = the final cumulative count of each health zone.
    _total_cases = (
        cases.sort_values("date")
        .groupby("nom")["cumulative_confirmed_cases"]
        .last()
        .sum()
    )
    # Colours: a 3-column TSV with no header -- category (country, division,
    # location, ...), name and hex colour. Nested by category, so that e.g.
    # colors["location"]["Damas"] == "#B9BC4A".
    _colors_tsv = pd.read_csv(
        COLORS_TSV,
        sep="\t",
        header=None,
        names=["category", "name", "color"],
        dtype=str,
    )
    colors = {
        _category: dict(zip(_rows["name"], _rows["color"]))
        for _category, _rows in _colors_tsv.groupby("category")
    }

    print(f"{len(genomes)} genomes (DRC, 2026 sample dates)")
    print(
        f"{int(_total_cases)} confirmed cases"
        f" across {cases['nom'].nunique()} health zones"
        f" ({len(cases)} rows)"
    )
    print(
        "colours: "
        + ", ".join(f"{_k} ({len(_v)})" for _k, _v in sorted(colors.items()))
    )
    return cases, colors, genomes


@app.cell
def _(cases, colors, genomes, pd):
    # --- Per-location summary: cases, sequences and assigned colour ---
    # Every name appearing in *either* dataset gets a row, so a name present in
    # only one of them (i.e. a mismatched spelling) shows up with a zero, and a
    # name missing from the colours TSV shows up with an empty colour.
    _case_totals = (
        cases.sort_values("date")
        .groupby("nom")["cumulative_confirmed_cases"]
        .last()
    )
    _sequence_totals = genomes.groupby("location").size()

    # Province: `province` in the cases TSV, `division` in the genome metadata.
    # Prefer the cases TSV and fall back to the metadata for locations it
    # doesn't cover.
    _provinces = cases.groupby("nom")["province"].first()
    _provinces = _provinces.combine_first(
        genomes.groupby("location")["division"].first()
    )

    summary = pd.DataFrame(
        {"confirmed_cases": _case_totals, "sequences": _sequence_totals}
    ).fillna(0)
    summary.index.name = "location"
    summary = summary.astype(int)
    # Nothing to say about a location with no cases and no genomes.
    summary = summary[(summary["confirmed_cases"] > 0) | (summary["sequences"] > 0)]
    summary.insert(0, "province", _provinces.reindex(summary.index).fillna(""))
    summary["color"] = [
        colors.get("location", {}).get(_name, "") for _name in summary.index
    ]
    summary["in_cases"] = summary.index.isin(_case_totals.index)
    summary["in_genomes"] = summary.index.isin(_sequence_totals.index)
    summary = summary.sort_values(
        ["confirmed_cases", "sequences"], ascending=False
    )

    print(summary.to_string())
    print()
    print(f"{len(summary)} locations across both datasets")
    print(f"{(summary['color'] == '').sum()} with no colour in the colours TSV")
    print(f"{(~summary['in_cases']).sum()} absent from the cases TSV")
    print(f"{(~summary['in_genomes']).sum()} absent from the genome metadata")
    return (summary,)


@app.cell
def _(Path, np, pd, plt, summary):
    # --- Cases vs sequences, one point per health zone ---
    # Point colours are the per-location identity colours from the workflow's
    # colours TSV, so they match the tree & map; a location with no assigned
    # colour is drawn grey. Marker shape carries the province. Axes are linear
    # so that the zero-case and zero-sequence locations -- the interesting ones
    # -- stay on the plot. Two panels: everything, then the crowded corner.
    NO_COLOR = "#cccccc"
    LABEL_TOP_N = 8  # per panel, label this many by cases and this many by sequences
    ZOOM_XLIM = (0, 450)
    ZOOM_YLIM = (0, 80)
    MARKERS = {"Ituri": "o", "Nord-Kivu": "^", "Haut-Uele": "s"}
    OTHER_MARKER = "x"  # any other province
    TREND_PROVINCES = ["Ituri", "Nord-Kivu", "Haut-Uele"]
    PAD_FRACTION = 0.04  # blank margin around the zoom panel's limits



    _ink = "#0b0b0b"
    _ink_muted = "#52514e"

    # Ordinary least-squares fit of sequences ~ confirmed cases per province,
    # over every health zone of that province (not just the zoomed subset).
    # Reported as a table rather than drawn: the fits are unweighted over
    # zones, so a single large zone can set a province's slope.
    _rows = []
    for _province in TREND_PROVINCES:
        _points = summary[summary["province"] == _province]
        if len(_points) < 2:
            continue
        _x = _points["confirmed_cases"].to_numpy(dtype=float)
        _y = _points["sequences"].to_numpy(dtype=float)
        _slope, _ = np.polyfit(_x, _y, 1)
        _rows.append(
            {
                "province": _province,
                "zones": len(_points),
                "cases": int(_x.sum()),
                "sequences": int(_y.sum()),
                "genomes_per_case": round(_slope, 5),
                "r2": round(float(np.corrcoef(_x, _y)[0, 1] ** 2), 2),
            }
        )
    # Printed as markdown so it can be pasted straight into a .md file.
    print(
        pd.DataFrame(_rows).set_index("province").to_markdown()
        if _rows
        else "no province had enough zones to fit"
    )

    def _draw(ax, frame):
        # One scatter call per marker, since a scatter takes a single marker.
        for _marker in list(MARKERS.values()) + [OTHER_MARKER]:
            _is_other = _marker == OTHER_MARKER
            _wanted = (
                ~frame["province"].isin(MARKERS)
                if _is_other
                else frame["province"].map(MARKERS) == _marker
            )
            _points = frame[_wanted]
            if _points.empty:
                continue
            ax.scatter(
                _points["confirmed_cases"],
                _points["sequences"],
                s=350,
                marker=_marker,
                # "x" is a stroked marker: it needs a linewidth to show up,
                # and takes its colour from the edge rather than the face.
                c=[_c or NO_COLOR for _c in _points["color"]],
                alpha=0.5,
                linewidths=2 if _is_other else 0,
                zorder=3,
            )

        # Direct labels for the extremes only; 70-odd labels would be unreadable.
        _to_label = set(frame.nlargest(LABEL_TOP_N, "confirmed_cases").index) | set(
            frame.nlargest(LABEL_TOP_N, "sequences").index
        )
        # Stagger successive labels above/below to limit collisions between
        # points that sit close together (several zones share sequences == 0).
        _ordered = frame.loc[list(_to_label)].sort_values("confirmed_cases")
        for _i, (_name, _row) in enumerate(_ordered.iterrows()):
            ax.annotate(
                _name,
                (_row["confirmed_cases"], _row["sequences"]),
                textcoords="offset points",
                xytext=(11, 4) if _i % 2 == 0 else (11, -13),
                fontsize=10,
                color=_ink_muted,
            )

        ax.set_xlabel("confirmed cases", color=_ink, fontsize=13)
        ax.margins(0.07)
        ax.grid(color="0.9", linewidth=0.6, zorder=0)
        ax.set_axisbelow(True)
        for _spine in ("top", "right"):
            ax.spines[_spine].set_visible(False)
        ax.tick_params(colors=_ink_muted, labelsize=12)

    scatter_fig, _axes = plt.subplots(1, 2, figsize=(15, 7))

    _draw(_axes[0], summary)
    _axes[0].set_ylabel("sequenced genomes", color=_ink, fontsize=13)
    # _axes[0].set_title("All health zones", color=_ink, fontsize=16, loc="left")

    # Right panel: the same data, zoomed on the crowded bottom-left corner.
    _zoomed = summary[
        summary["confirmed_cases"].between(*ZOOM_XLIM)
        & summary["sequences"].between(*ZOOM_YLIM)
    ]
    _draw(_axes[1], _zoomed)
    # Pad the limits so that (0, 0) sits off the axes, as on the left panel.
    _x_pad = PAD_FRACTION * (ZOOM_XLIM[1] - ZOOM_XLIM[0])
    _y_pad = PAD_FRACTION * (ZOOM_YLIM[1] - ZOOM_YLIM[0])
    _axes[1].set_xlim(ZOOM_XLIM[0] - _x_pad, ZOOM_XLIM[1] + _x_pad)
    _axes[1].set_ylim(ZOOM_YLIM[0] - _y_pad, ZOOM_YLIM[1] + _y_pad)
    # _axes[1].set_title(
    #     f"Zoom",
    #     color=_ink, fontsize=16, loc="left",
    # )

    # Marker shape = province, so it needs a legend (colour is identity only).
    _province_handles = [
        plt.Line2D(
            [], [], linestyle="none", marker=_marker, markersize=15,
            color=_ink_muted, markerfacecolor="none" if _marker == OTHER_MARKER else _ink_muted,
        )
        for _marker in list(MARKERS.values()) + [OTHER_MARKER]
    ]
    _leg2 = scatter_fig.legend(
        _province_handles,
        list(MARKERS) + ["other province"],
        frameon=False, loc="upper right", ncol=4,
    )
    for _text in _leg2.get_texts():
        _text.set_color(_ink)

    # scatter_fig.suptitle(
    #     "Sequencing coverage by health zone",
    #     color=_ink, fontsize=19, x=0.012, ha="left",
    # )
    scatter_fig.tight_layout(rect=(0, 0, 1, 0.93))
    scatter_fig.savefig(
        (Path(__file__).parent if "__file__" in globals() else Path.cwd())
        / "results/seqs-vs-cases.png",
        dpi=150,
        bbox_inches="tight",
    )
    scatter_fig  # display inline in the notebook
    return


@app.cell
def _(cases, genomes):
    # --- Derive cumulative series, optionally filtered to one province ---
    def genomes_cumulative(province=None, date_column="date_submitted"):
        # Cumulative count of genomes over time (DRC; `genomes` is already
        # filtered to country == DRC). province=None keeps the whole country.
        # `date_submitted` counts a genome on the day it was submitted,
        # `date` on the day the sample was taken.
        _df = (
            genomes
            if province is None
            else genomes[genomes["division"] == province]
        )
        return _df.groupby(date_column).size().sort_index().cumsum()

    def cases_cumulative(province=None):
        # Combined cumulative confirmed cases over time. Zones report on
        # different days, so pivot zones to columns, carry each zone's last
        # known cumulative value forward, treat pre-report days as 0, then sum
        # across zones.
        _df = cases if province is None else cases[cases["province"] == province]
        _wide = (
            _df.pivot_table(
                index="date",
                columns="nom",
                values="cumulative_confirmed_cases",
                aggfunc="last",
            )
            .sort_index()
            .ffill()
            .fillna(0)
        )
        return _wide.sum(axis=1)

    return cases_cumulative, genomes_cumulative


@app.cell
def _(cases_cumulative, genomes_cumulative, mdates, pd, plt):
    # --- 2x2 grid: the whole country, then one panel per province ---
    # Categorical colours (validated default palette): orange for cases, and
    # two steps of one purple for the genome series, since those two are the
    # same quantity counted on a different date. All three share a unit.
    C_CASES = "#fd8d3c"
    C_GENOMES_SAMPLED = "#b2abd2"
    C_GENOMES_SUBMITTED = "#542788"
    INK = "#0b0b0b"
    INK_MUTED = "#52514e"
    GRID = "0.9"
    BAND = "0.96"  # alternate-month shading, lighter than the gridlines

    # --- Tweakable knobs ---
    TICK_FONTSIZE = 12     # font size for both x and y tick labels
    MONTH_FORMAT = "%b"    # label between ticks; "%B" for July instead of Jul
                           # (full names collide at this figure width)
    SHARE_Y = False        # True -> all panels share one y-axis range
    YEAR_LABEL = "2026"    # the month labels carry no year, so name it here
    SHADE_FROM = "2026-06"  # first shaded month; every 2nd month from here

    LABELS = [
        "Confirmed cases",
        "Sequenced genomes (sampled date)",
        "Sequenced genomes (submitted date)",
    ]

    # (title, province) per panel, row-major. None = the whole country.
    PANELS = [
        ("DRC", None),
        ("Ituri", "Ituri"),
        ("Haut-Uele", "Haut-Uele"),
        ("Nord-Kivu", "Nord-Kivu"),
    ]

    fig, axes = plt.subplots(2, 2, figsize=(13, 9), sharex=True, sharey=SHARE_Y)

    _handles = None
    for _ax, (_title, _province) in zip(axes.flat, PANELS):
        _cases = cases_cumulative(_province)
        _sampled = genomes_cumulative(_province, date_column="date")
        _submitted = genomes_cumulative(_province, date_column="date_submitted")

        (_l1,) = _ax.plot(
            _cases.index, _cases.values,
            color=C_CASES, linewidth=4,
        )
        (_l2,) = _ax.plot(
            _sampled.index, _sampled.values,
            color=C_GENOMES_SAMPLED, linewidth=4,
        )
        (_l3,) = _ax.plot(
            _submitted.index, _submitted.values,
            color=C_GENOMES_SUBMITTED, linewidth=4,
        )
        _handles = [_l1, _l2, _l3]

        _ax.set_title(_title, color=INK, fontsize=20, loc="left")
        _ax.set_yscale("log")  # cumulative counts span orders of magnitude
        _ax.set_ylim(bottom=1)  # log axis: start at a count of 1 (0s are masked)
        _ax.margins(x=0.02)
        _ax.grid(axis="y", color=GRID, linewidth=0.8, linestyle=":", zorder=0)
        _ax.set_axisbelow(True)
        for _spine in ("top", "right"):
            _ax.spines[_spine].set_visible(False)
        _ax.tick_params(colors=INK_MUTED, labelsize=TICK_FONTSIZE)

    # Shade alternate whole months, so the month labels have something to sit
    # against. Drawn below the (axisbelow) gridlines, and the panels' x-limits
    # are restored afterwards so that the bands don't stretch the axis.
    _anchor = pd.Timestamp(SHADE_FROM)
    _xlim = axes.flat[0].get_xlim()
    _months = pd.date_range(
        pd.Timestamp(mdates.num2date(_xlim[0])).tz_localize(None).normalize(),
        pd.Timestamp(mdates.num2date(_xlim[1])).tz_localize(None).normalize(),
        freq="MS",
    )
    for _ax in axes.flat:
        for _month in _months:
            _offset = (_month.year - _anchor.year) * 12 + _month.month - _anchor.month
            if _offset % 2:
                continue
            _ax.axvspan(
                _month,
                _month + pd.offsets.MonthBegin(1),
                color=BAND, linewidth=0, zorder=0,
            )
        _ax.set_xlim(*_xlim)

    # Shared count label on the left column, date label on the bottom row.
    for _ax in axes[:, 0]:
        _ax.set_ylabel("count", color=INK, fontsize=16)
    for _ax in axes[1, :]:
        # _ax.set_xlabel(YEAR_LABEL, color=INK, fontsize=16)
        # Ticks on the 1st of each month, with the month named *between* them:
        # an unlabelled major tick at the month boundary, and an unticked minor
        # "tick" at mid-month that carries the label.
        _ax.xaxis.set_major_locator(mdates.MonthLocator())
        _ax.xaxis.set_major_formatter(mdates.DateFormatter(""))
        _ax.xaxis.set_minor_locator(mdates.MonthLocator(bymonthday=16))
        _ax.xaxis.set_minor_formatter(mdates.DateFormatter(MONTH_FORMAT))
        _ax.tick_params(
            axis="x", which="minor",
            length=0, colors=INK_MUTED, labelsize=TICK_FONTSIZE,
        )

    # One shared legend for the whole figure (three series).
    _leg = fig.legend(
        _handles, LABELS,
        frameon=False, loc="upper right", ncol=3,
    )
    for _text in _leg.get_texts():
        _text.set_color(INK)

    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig  # display inline in the notebook
    return (fig,)


@app.cell
def _(Path, fig):
    # --- Save the single PNG ---
    _out = (
        Path(__file__).parent if "__file__" in globals() else Path.cwd()
    ) / "results/lags.png"
    fig.savefig(_out, dpi=150, bbox_inches="tight")
    _out
    return


if __name__ == "__main__":
    app.run()
