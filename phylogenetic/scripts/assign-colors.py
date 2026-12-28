#!/usr/bin/env python3
"""
Generate colors.tsv for augur export based on geographic ordering, color schemes,
and traits present in the metadata.

Supports standard 2-column lines (`field<tab>value`) assigned across the full
color scheme, as well as an optional 3rd column specifying a per-group palette:
  - `rainbow:START-END`  slice of the finest scheme in `--color-schemes` (0..1)
  - `#RRGGBB-#RRGGBB`    linear RGB gradient between two hex colors
  - `#RRGGBB`            fixed hex color

One or more ordering TSVs may be supplied. When more than one is given, each
file must define a mutually exclusive set of fields (first column): a field may
not be defined across two files, as that would require merging their orderings.
"""

import argparse
import re
import pandas as pd

HEX_RE = re.compile(r"^#[0-9A-Fa-f]{6}$")
GRADIENT_RE = re.compile(r"^(#[0-9A-Fa-f]{6})-(#[0-9A-Fa-f]{6})$")
RAINBOW_RE = re.compile(r"^rainbow:([0-9]*\.?[0-9]+)-([0-9]*\.?[0-9]+)$")


def parse_hex(hex_color: str) -> tuple[int, int, int]:
    """Convert `#RRGGBB` to an `(r, g, b)` tuple."""
    return (
        int(hex_color[1:3], 16),
        int(hex_color[3:5], 16),
        int(hex_color[5:7], 16),
    )


def format_hex(r: int, g: int, b: int) -> str:
    """Convert `(r, g, b)` ints to `#RRGGBB`."""
    return f"#{r:02X}{g:02X}{b:02X}"


def interpolate_gradient(start_hex: str, end_hex: str, count: int) -> list[str]:
    """Return `count` colors linearly interpolated between two hex colors."""
    r1, g1, b1 = parse_hex(start_hex)
    r2, g2, b2 = parse_hex(end_hex)
    if count == 1:
        return [format_hex(round((r1 + r2) / 2), round((g1 + g2) / 2), round((b1 + b2) / 2))]
    colors = []
    for i in range(count):
        t = i / (count - 1)
        colors.append(
            format_hex(
                round(r1 + t * (r2 - r1)),
                round(g1 + t * (g2 - g1)),
                round(b1 + t * (b2 - b1)),
            )
        )
    return colors


def sample_scheme(schemes: dict[int, list[str]], count: int) -> list[str]:
    """Select `count` colors from `schemes`, wrapping if `count` exceeds available schemes."""
    max_n = len(schemes)
    if count <= max_n:
        return list(schemes[count])
    print(f"WARNING: insufficient colours available ({max_n} < {count}) - reusing colours!")
    remain = count
    colors: list[str] = []
    while remain > 0:
        if remain > max_n:
            colors.extend(schemes[max_n])
            remain -= max_n
        else:
            colors.extend(schemes[remain])
            remain = 0
    return colors


def colors_for_palette(
    palette: str | None, count: int, schemes: dict[int, list[str]]
) -> list[str]:
    """Generate `count` colors for a given palette specification."""
    if palette is None:
        return sample_scheme(schemes, count)
    if HEX_RE.match(palette):
        return [palette.upper()] * count
    if m := GRADIENT_RE.match(palette):
        return interpolate_gradient(m.group(1), m.group(2), count)
    if m := RAINBOW_RE.match(palette):
        lo, hi = float(m.group(1)), float(m.group(2))
        if not (0.0 <= lo <= hi <= 1.0):
            raise ValueError(f"Invalid rainbow range in palette {palette!r}: expected 0 <= start <= end <= 1")
        finest = schemes[len(schemes)]
        last = len(finest) - 1
        if count == 1:
            return [finest[round(((lo + hi) / 2) * last)]]
        return [
            finest[round((lo + (i / (count - 1)) * (hi - lo)) * last)]
            for i in range(count)
        ]
    raise ValueError(f"Unrecognized palette specification: {palette!r}")


def parse_ordering(path: str) -> dict[str, list[tuple[str, str | None]]]:
    """Parse one ordering TSV into `{field: [(value, palette_or_None), ...]}`."""
    assignment: dict[str, list[tuple[str, str | None]]] = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            fields = stripped.split("\t")
            if len(fields) == 2:
                name, trait, palette = fields[0], fields[1], None
            elif len(fields) == 3:
                name, trait, palette = fields[0], fields[1], fields[2]
            else:
                print(f"WARNING: Could not decode color ordering line: {line}")
                continue
            assignment.setdefault(name, []).append((trait, palette))
    return assignment


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Assign colors based on defined geographic ordering of traits.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--ordering",
        type=str,
        required=True,
        nargs="+",
        help=(
            "One or more input TSVs defining color ordering: "
            "`field<tab>value[<tab>palette]`. When multiple files are given, each "
            "must define a mutually exclusive set of fields (no field may appear in "
            "more than one file)."
        ),
    )
    parser.add_argument(
        "--color-schemes",
        type=str,
        required=True,
        help="Input color schemes TSV where line N has N tab-separated hex colors.",
    )
    parser.add_argument(
        "--metadata",
        type=str,
        help="If provided, restrict colors to trait values present in metadata.",
    )
    parser.add_argument(
        "--output",
        type=str,
        required=True,
        help="Output colors TSV file to be passed to augur export.",
    )
    args = parser.parse_args()

    # Map trait_name -> list of (trait_value, palette_or_None), merged across
    # ordering files while enforcing that each field is defined in exactly one.
    assignment: dict[str, list[tuple[str, str | None]]] = {}
    for path in args.ordering:
        file_assignment = parse_ordering(path)
        overlap = set(file_assignment) & set(assignment)
        if overlap:
            raise ValueError(
                f"Ordering file {path!r} redefines field(s) {sorted(overlap)} "
                "already defined in an earlier --ordering file; each field must be "
                "defined in exactly one ordering TSV."
            )
        assignment.update(file_assignment)

    if args.metadata:
        metadata = pd.read_csv(args.metadata, delimiter="\t", low_memory=False)
        for name in list(assignment.keys()):
            if name in metadata.columns:
                if "focal" in metadata.columns and metadata["focal"].dtype == "bool":
                    present = set(metadata.loc[metadata["focal"], name].dropna().unique())
                else:
                    present = set(metadata[name].dropna().unique())
                assignment[name] = [
                    (trait, palette) for trait, palette in assignment[name] if trait in present
                ]

    schemes: dict[int, list[str]] = {}
    with open(args.color_schemes, encoding="utf-8") as fh:
        for counter, line in enumerate(fh, 1):
            schemes[counter] = line.strip().split("\t")

    with open(args.output, "w", encoding="utf-8") as fh:
        for trait_name, entries in assignment.items():
            if not entries:
                print(f"No traits found for {trait_name}")
                continue

            # Assign colors per palette group, then emit in original ordering
            grouped: dict[str | None, list[str]] = {}
            for trait_value, palette in entries:
                grouped.setdefault(palette, []).append(trait_value)

            color_lookup: dict[tuple[str, str | None], str] = {}
            for palette, values in grouped.items():
                palette_colors = colors_for_palette(palette, len(values), schemes)
                for trait_value, color in zip(values, palette_colors):
                    color_lookup[(trait_value, palette)] = color

            for trait_value, palette in entries:
                fh.write(f"{trait_name}\t{trait_value}\t{color_lookup[(trait_value, palette)]}\n")
            fh.write("\n")


if __name__ == "__main__":
    main()
