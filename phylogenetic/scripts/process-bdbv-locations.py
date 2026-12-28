#!/usr/bin/env python3
"""
Add reconstructed and epicenter location columns to the BDBV metadata, and
generate the matching lat-long entries so maintainers don't have to duplicate
them by hand.

Copies the existing `location` column into two new columns:
  - `location_reconstructed`: a verbatim copy of `location`, used as the trait
    whose ancestral state is reconstructed up the tree.
  - `location_epicenter`: a copy of `location_reconstructed` in which the
    epicenter health zones are collapsed into a single combined value.

The input lat-longs TSV is expected to provide coordinates for the `location`
key only. This script copies those coordinates to matching `location_reconstructed`
and `location_epicenter` entries (collapsing the epicenter zones into a single
`EPICENTER_JOINT_NAME` entry) and appends them to the output lat-longs TSV.

Likewise, the input color-ordering TSV is expected to define the `location` key
only. This script copies those definitions (value + palette, preserving order)
to matching `location_reconstructed` and `location_epicenter` entries, again
collapsing the epicenter zones into a single `EPICENTER_JOINT_NAME` entry (given
the `EPICENTER_COLOR_PALETTE` palette), and appends them to the output TSV.
"""

import argparse
import csv
import sys

ORIGINAL_KEY = "location"
INFERRED_KEY = "location_reconstructed"
AUGMENTED_KEY = "location_epicenter"

EPICENTER_ZONES = ["Bunia", "Mongbwalu", "Rwampara"]
EPICENTER_JOINT_NAME = "Bunia|Mongbwalu|Rwampara"
EPICENTER_LAT_LONG_VALUE = (1.6988203333, 30.1275513333)
EPICENTER_COLOR_PALETTE = 'rainbow:0.13-0.88'


def process_metadata(metadata_path, output_path, log):
    """
    Write the metadata to `output_path` with the added `location_reconstructed`
    and `location_epicenter` columns, and return the set of observed `location`
    values (in first-seen order).
    """
    observed_locations = {}  # dict used as an ordered set
    epicenter_count = 0
    missing_count = 0

    with open(output_path, "w") as output, open(metadata_path, "r") as metadata:
        metadata_reader = csv.DictReader(metadata, delimiter="\t")
        header = metadata_reader.fieldnames + [INFERRED_KEY, AUGMENTED_KEY]

        writer = csv.DictWriter(output, fieldnames=header, delimiter="\t")
        writer.writeheader()

        for row in metadata_reader:
            location = (row.get(ORIGINAL_KEY) or "").strip()
            if not location or location == "?":  # some samples do not have locations in the metadata; '?' marks missing data for `augur traits`
                row[INFERRED_KEY] = "?"
                row[AUGMENTED_KEY] = "?"
                missing_count += 1
            else:
                observed_locations[location] = None
                row[INFERRED_KEY] = location
                if location in EPICENTER_ZONES:
                    row[AUGMENTED_KEY] = EPICENTER_JOINT_NAME
                    epicenter_count += 1
                else:
                    row[AUGMENTED_KEY] = location
            writer.writerow(row)

    log.write(f"Writing {INFERRED_KEY} as a copy of {ORIGINAL_KEY}\n")
    log.write(f"Writing {AUGMENTED_KEY} as a copy of {ORIGINAL_KEY}, merging epicenter locations into a single value\n")
    log.write(f"{epicenter_count} Samples recorded as {AUGMENTED_KEY} = {EPICENTER_JOINT_NAME}\n")
    log.write(f"{missing_count} Samples recorded as missing ('?') for {INFERRED_KEY} and {AUGMENTED_KEY}\n")

    return list(observed_locations)


def read_lat_longs(lat_longs_path):
    """
    Read the lat-longs TSV, returning:
      - `raw_lines`: every line verbatim (comments and empty lines included), so
        the output can preserve the input file's structure.
      - `location_coords`: {value: (lat, long)} for rows with the `location` key,
        preserving the lat/long strings exactly as written.
    """
    raw_lines = []
    location_coords = {}

    with open(lat_longs_path, "r") as fh:
        for line in fh:
            raw_lines.append(line.rstrip("\n"))
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            fields = line.rstrip("\n").split("\t")
            if len(fields) < 4:
                continue
            key, value, lat, lon = fields[0], fields[1], fields[2], fields[3]
            if key == ORIGINAL_KEY:
                location_coords[value] = (lat, lon)

    return raw_lines, location_coords


def write_lat_longs(output_path, raw_lines, location_coords, observed_locations, log):
    """
    Write out the lat-longs TSV: the original lines verbatim, followed by
    generated `location_reconstructed` and `location_epicenter` entries derived
    from the `location` values.
    """
    # Loudly warn about any observed location missing coordinates
    missing = [loc for loc in observed_locations if loc not in location_coords]
    if missing:
        banner = "!" * 72
        warning = (
            f"\n{banner}\n"
            f"WARNING: {len(missing)} location value(s) in the metadata have no "
            f"entry under the '{ORIGINAL_KEY}' key in the lat-longs TSV:\n"
            + "\n".join(f"  - {loc}" for loc in missing)
            + f"\nThese will NOT be given coordinates for '{INFERRED_KEY}' / "
            f"'{AUGMENTED_KEY}'.\n{banner}\n"
        )
        print(warning, file=sys.stderr)
        log.write(warning)

    with open(output_path, "w") as output:
        for line in raw_lines:
            output.write(f"{line}\n")

        # location_reconstructed: a copy of every location
        output.write(f"\n# {INFERRED_KEY} (generated from the '{ORIGINAL_KEY}' key by process-bdbv-locations.py)\n")
        count = 0
        for loc in location_coords:
            lat, lon = location_coords[loc]
            output.write(f"{INFERRED_KEY}\t{loc}\t{lat}\t{lon}\n")
            count+=1
        log.write(f"Writing {count} lat-long values for {INFERRED_KEY}\n")


        # location_epicenter: a copy of every observed location, with the
        # epicenter zones collapsed into a single combined entry
        count = 0
        output.write(f"\n# {AUGMENTED_KEY} (generated from the '{ORIGINAL_KEY}' key by process-bdbv-locations.py for values found in the metadata)\n")
        for loc in location_coords:
            if loc in EPICENTER_ZONES or loc not in location_coords:
                continue
            lat, lon = location_coords[loc]
            output.write(f"{AUGMENTED_KEY}\t{loc}\t{lat}\t{lon}\n")
            count+=1
        epi_lat, epi_lon = EPICENTER_LAT_LONG_VALUE
        output.write(f"{AUGMENTED_KEY}\t{EPICENTER_JOINT_NAME}\t{epi_lat}\t{epi_lon}\n")
        count+=1
        log.write(f"Writing {count} lat-long values for {AUGMENTED_KEY} (including one for {EPICENTER_JOINT_NAME})\n")


def read_color_ordering(color_ordering_path):
    """
    Read the color-ordering TSV, returning:
      - `raw_lines`: every line verbatim (comments and empty lines included), so
        the output can preserve the input file's structure.
      - `location_rows`: list of (value, palette_or_None) for rows with the
        `location` key, in file order (order matters for color assignment).
    """
    raw_lines = []
    location_rows = []

    with open(color_ordering_path, "r") as fh:
        for line in fh:
            raw_lines.append(line.rstrip("\n"))
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            fields = line.rstrip("\n").split("\t")
            if fields[0] != ORIGINAL_KEY or len(fields) < 2:
                continue
            value = fields[1]
            palette = fields[2] if len(fields) >= 3 and fields[2] != "" else None
            location_rows.append((value, palette))

    return raw_lines, location_rows


def _ordering_row(key, value, palette):
    """Format a color-ordering row, omitting the palette column when there is none."""
    if palette is None:
        return f"{key}\t{value}\n"
    return f"{key}\t{value}\t{palette}\n"


def write_color_ordering(output_path, raw_lines, location_rows, log):
    """
    Write out the color-ordering TSV: the original lines verbatim, followed by
    generated `location_reconstructed` and `location_epicenter` entries copied
    (in order, with palettes) from the `location` definitions. The epicenter
    zones are collapsed into a single combined entry at the position of the first
    such zone, given the `EPICENTER_COLOR_PALETTE` palette.
    """
    with open(output_path, "w") as output:
        for line in raw_lines:
            output.write(f"{line}\n")

        # location_reconstructed: a verbatim copy of the 'location' ordering
        output.write(f"\n# {INFERRED_KEY} (generated from the '{ORIGINAL_KEY}' key by process-bdbv-locations.py)\n")
        for value, palette in location_rows:
            output.write(_ordering_row(INFERRED_KEY, value, palette))
        log.write(f"Writing {len(location_rows)} color-ordering values for {INFERRED_KEY}\n")

        # location_epicenter: a copy of the 'location' ordering with the epicenter
        # zones collapsed into a single combined entry
        output.write(f"\n# {AUGMENTED_KEY} (generated from the '{ORIGINAL_KEY}' key by process-bdbv-locations.py)\n")
        count = 0
        joint_written = False
        for value, palette in location_rows:
            if value in EPICENTER_ZONES:
                if not joint_written:
                    output.write(_ordering_row(AUGMENTED_KEY, EPICENTER_JOINT_NAME, EPICENTER_COLOR_PALETTE))
                    joint_written = True
                    count += 1
                continue
            output.write(_ordering_row(AUGMENTED_KEY, value, palette))
            count += 1

        if not joint_written:
            # No epicenter zone was present in the ordering; append the combined
            # entry so the epicenter trait value still receives a color.
            output.write(_ordering_row(AUGMENTED_KEY, EPICENTER_JOINT_NAME, EPICENTER_COLOR_PALETTE))
            count += 1
            log.write(f"WARNING: no epicenter zones {EPICENTER_ZONES} found in the color ordering; appended {EPICENTER_JOINT_NAME} at the end\n")

        log.write(f"Writing {count} color-ordering values for {AUGMENTED_KEY} (including one for {EPICENTER_JOINT_NAME})\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--metadata", required=True, help="Input metadata TSV")
    parser.add_argument("--lat-longs", required=True, help="Input lat-longs TSV (providing the 'location' key)")
    parser.add_argument("--color-ordering", required=True, help="Input color-ordering TSV (providing the 'location' key)")
    parser.add_argument("--output", required=True, help="Output metadata TSV with added location columns")
    parser.add_argument("--output-lat-longs", required=True, help="Output lat-longs TSV with generated entries")
    parser.add_argument("--output-color-ordering", required=True, help="Output color-ordering TSV with generated entries")
    parser.add_argument("--log", required=True, help="Log file")

    args = parser.parse_args()

    with open(args.log, "w") as log:
        observed_locations = process_metadata(args.metadata, args.output, log)

        raw_lines, location_coords = read_lat_longs(args.lat_longs)
        write_lat_longs(args.output_lat_longs, raw_lines, location_coords, observed_locations, log)

        raw_lines, location_rows = read_color_ordering(args.color_ordering)
        write_color_ordering(args.output_color_ordering, raw_lines, location_rows, log)
