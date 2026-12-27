#!/usr/bin/env python3
"""
Add reconstructed and epicenter location columns to the BDBV metadata.

Copies the existing `location` column into two new columns:
  - `location_reconstructed`: a verbatim copy of `location`, used as the trait
    whose ancestral state is reconstructed up the tree.
  - `location_epicenter`: a copy of `location_reconstructed` in which the
    epicenter health zones are collapsed into a single combined value.
"""

import argparse
import csv

ORIGINAL_KEY = "location"
INFERRED_KEY = "location_reconstructed"
AUGMENTED_KEY = "location_epicenter"

EPICENTER_ZONES = ["Bunia", "Mongbwalu", "Rwampara"]
EPICENTER_JOINT_NAME = "Bunia|Mongbwalu|Rwampara"


def process_locations(metadata_path, output_path, log_path):
    epicenter_count = 0

    with open(output_path, "w") as output, open(metadata_path, "r") as metadata, open(log_path, "w") as log:
        metadata_reader = csv.DictReader(metadata, delimiter="\t")
        header = metadata_reader.fieldnames + [INFERRED_KEY, AUGMENTED_KEY]

        writer = csv.DictWriter(output, fieldnames=header, delimiter="\t")
        writer.writeheader()

        for row in metadata_reader:
            location = row.get(ORIGINAL_KEY)
            if not location:  # some samples do not have locations in the metadata
                writer.writerow(row)
                continue
            else:
                row[INFERRED_KEY] = row[ORIGINAL_KEY]
                if row[INFERRED_KEY] in EPICENTER_ZONES:
                    row[AUGMENTED_KEY] = EPICENTER_JOINT_NAME
                    epicenter_count += 1
                else:
                    row[AUGMENTED_KEY] = row[INFERRED_KEY]
            writer.writerow(row)

        log.write(f"Writing {INFERRED_KEY} as a copy of {ORIGINAL_KEY}\n")
        log.write(f"Writing {AUGMENTED_KEY} as a copy of {ORIGINAL_KEY}, merging epicenter locations into a single value\n")
        log.write(f"{epicenter_count} Samples recorded as {AUGMENTED_KEY} = {EPICENTER_JOINT_NAME}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata", required=True, help="Input metadata TSV")
    parser.add_argument("--output", required=True, help="Output metadata TSV with added location columns")
    parser.add_argument("--log", required=True, help="Log file recording the epicenter sample count")

    args = parser.parse_args()

    process_locations(args.metadata, args.output, args.log)
