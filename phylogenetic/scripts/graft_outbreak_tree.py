#!/usr/bin/env python3
"""Replace the 2026-outbreak subtree of the backbone tree with the topology
inferred by the dedicated outbreak build.

The all-outbreaks build re-infers the outbreak at low density, which leaves its
base an unresolved rake that absorbs the long outbreak stem and makes derived
markers look ancestral. The dedicated outbreak build resolves the same region.
Grafting keeps the historical backbone and the stem while taking the outbreak
topology from the build that gets it right.

The merged tree is pruned to the strains of the grafted build's own subsample,
so that the tips match the alignment and metadata used downstream.
"""
import argparse
import csv
import sys

from Bio import Phylo


def tip_names(clade):
    return {t.name for t in clade.get_terminals()}


def read_strains(path):
    with open(path, newline="") as fh:
        reader = csv.reader(fh, delimiter="\t")
        next(reader)  # header; the first column is the strain id
        return {row[0] for row in reader if row}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backbone-tree", required=True)
    ap.add_argument("--outbreak-tree", required=True)
    ap.add_argument("--metadata", required=True,
                    help="metadata of the grafted build; its strains define "
                         "the tips the merged tree is pruned to")
    ap.add_argument("--prefix", default="OB_",
                    help="prefix applied to the donor tree's internal node names")
    ap.add_argument("--output", required=True)
    args = ap.parse_args()

    big = Phylo.read(args.backbone_tree, "newick")
    small = Phylo.read(args.outbreak_tree, "newick")
    keep = read_strains(args.metadata)

    big_tips = tip_names(big.root)
    small_tips = tip_names(small.root)
    shared = big_tips & small_tips

    print(f"backbone tips      : {len(big_tips)}")
    print(f"outbreak tips      : {len(small_tips)}")
    print(f"shared             : {len(shared)}")
    print(f"strains to keep    : {len(keep)}")

    if not shared:
        sys.exit("no shared tips: the two builds do not overlap, cannot graft")

    # Where the outbreak sits in the backbone.
    mrca = big.common_ancestor(list(shared))
    mrca_tips = tip_names(mrca)
    intruders = mrca_tips - small_tips
    if intruders:
        sys.exit(f"{len(intruders)} tips inside the outbreak clade of the backbone "
                 f"are not in the outbreak build, e.g. {sorted(intruders)[:5]}; "
                 "grafting would drop them")
    print(f"backbone outbreak clade: {len(mrca_tips)} tips, no intruders")

    # Prune the backbone outside the outbreak clade to the strains we sampled.
    backbone_drop = (big_tips - mrca_tips) - keep
    for name in sorted(backbone_drop):
        big.prune(name)
    backbone_kept = (big_tips - mrca_tips) & keep
    print(f"backbone kept      : {len(backbone_kept)} "
          f"({len(backbone_drop)} pruned, not in this build's subsample)")

    # Prune the donor to the outbreak strains we sampled.
    donor_keep = small_tips & keep
    if not donor_keep:
        sys.exit("none of the outbreak build's tips are in this build's subsample")
    for name in sorted(small_tips - donor_keep):
        small.prune(name)
    print(f"outbreak kept      : {len(donor_keep)} "
          f"({len(small_tips - donor_keep)} pruned)")

    missing = keep - (backbone_kept | donor_keep)
    if missing:
        print(f"note: {len(missing)} subsampled strains are in neither source tree "
              f"and will not appear, e.g. {sorted(missing)[:5]}")

    # Both builds name internal nodes NODE_xxxx, so the donor's names collide
    # with the backbone's. Node data is keyed by name, so a collision silently
    # mixes up mutations between unrelated nodes. Prefix the donor's.
    renamed = 0
    for clade in small.find_clades():
        if clade.clades and clade.name:  # internal node
            clade.name = f"{args.prefix}{clade.name}"
            renamed += 1
    print(f"renamed {renamed} internal nodes of the outbreak tree ({args.prefix} prefix)")

    # Splice: keep the stem branch length, swap the clade beneath it.
    stem_length = mrca.branch_length
    new_clade = small.root
    new_clade.branch_length = stem_length
    # Keep the backbone's name for the spliced node, so the stem branch stays
    # identifiable in downstream node data.
    new_clade.name = mrca.name or "OUTBREAK_MRCA"

    path = big.get_path(mrca)
    if not path:
        sys.exit("the outbreak MRCA is the root of the backbone; nothing to graft onto")
    parent = path[-2] if len(path) >= 2 else big.root
    parent.clades[parent.clades.index(mrca)] = new_clade

    merged_tips = tip_names(big.root)
    internal = big.get_nonterminals()
    names = [c.name for c in internal if c.name]
    duplicates = {n for n in names if names.count(n) > 1}
    if duplicates:
        sys.exit(f"merged tree has duplicate internal node names: {sorted(duplicates)[:5]}")
    unexpected = merged_tips - keep
    if unexpected:
        sys.exit(f"merged tree has {len(unexpected)} tips that are not in this "
                 f"build's subsample, e.g. {sorted(unexpected)[:5]}")

    Phylo.write(big, args.output, "newick")
    print(f"\nwrote {args.output}: {len(merged_tips)} tips, "
          f"{len(internal)} internal nodes; stem branch length {stem_length}")


if __name__ == "__main__":
    main()
