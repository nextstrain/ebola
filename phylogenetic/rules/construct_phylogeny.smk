
# Outgroup sequences don't need corresponding metadata as they are intended to be removed by
# either `augur refine` or the `reroot_tree` rule
rule add_outgroup_sequence:
    input:
        sequences = "results/{species}/{build}/subsampled.fasta",
        outgroup = lambda w: config['outgroup'][f"{w.species}/{w.build}"],
    output:
        sequences = "results/{species}/{build}/subsampled-plus-outgroup.fasta",
    run:
        from Bio import SeqIO
        records = [record for path in [input.sequences, input.outgroup] for record in SeqIO.parse(path, "fasta")]
        lengths = {len(record.seq) for record in records}
        assert len(lengths) == 1, f"Sequences (incl. outgroup) must all be the same length, but found lengths {sorted(lengths)}"
        names = [record.name for record in records]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        assert not duplicates, f"Sequence names (incl. outgroup) must be unique, but these are duplicated: {duplicates}"
        SeqIO.write(records, output.sequences, "fasta")

def sites_to_mask(wildcards):
    build_options = config['mask'][f"{wildcards.species}/{wildcards.build}"]
    sites = build_options.get('sites')
    if not sites:
        return ""
    if not isinstance(sites, list):
        sites = [sites]
    return '--mask-sites ' + ' '.join(str(s) for s in sites)

rule mask:
    input:
        alignment=lambda w: f"results/{w.species}/{w.build}/subsampled-plus-outgroup.fasta" \
            if config.get('outgroup', {}).get(f"{w.species}/{w.build}", False) \
            else f"results/{w.species}/{w.build}/subsampled.fasta",
    output:
        alignment="results/{species}/{build}/masked.fasta",
    params:
        mask_beginning=lambda w: config['mask'][f"{w.species}/{w.build}"]['beginning'],
        mask_end=lambda w: config['mask'][f"{w.species}/{w.build}"]['end'],
        mask_sites =sites_to_mask
    shell:
        r"""
        augur mask --sequences {input.alignment} \
                    --mask-from-beginning {params.mask_beginning} \
                    --mask-from-end {params.mask_end} \
                    {params.mask_sites} \
                    --output {output.alignment}
        """


def alignment_for_tree(wildcards):
    """If masking is defined (for this build) this returns the masked alignment,
    else returns the unmasked (but subsampled) alignment
    """
    if config.get('mask', {}).get(f"{wildcards.species}/{wildcards.build}", False):
        return f"results/{wildcards.species}/{wildcards.build}/masked.fasta",
    return f"results/{wildcards.species}/{wildcards.build}/subsampled.fasta",


def args_for_tree(wildcards):
    build_options = config['tree'].get(f"{wildcards.species}/{wildcards.build}",False)
    if build_options:
        return build_options
    return '--tree-builder-args="-seed 0"'

rule tree:
    """Building tree"""
    input:
        alignment = alignment_for_tree,
    output:
        tree = "results/{species}/{build}/tree_raw.nwk"
    params:
       args =args_for_tree,
    benchmark:
        "benchmarks/{species}/{build}/tree.txt"
    log:
        "logs/{species}/{build}/tree.txt"
    threads: 4
    shell:
        r"""
        exec &> >(tee {log:q})

        augur tree \
            --alignment {input.alignment:q} \
            --output {output.tree:q} \
            {params.args} \
            --nthreads {threads:q} 
        """

rule collapse_zero_length_branches:
    """Collapse zero-length internal branches into polytomies.

    IQ-TREE does this itself given --polytomy, but that flag has no effect under
    CMAPLE (--tree-builder-args="--pathogen-force"), which always returns a fully
    resolved tree.
    """
    input:
        tree = "results/{species}/{build}/tree_raw.nwk"
    output:
        tree = "results/{species}/{build}/tree_raw_collapsed.nwk"
    params:
        threshold = 1e-8,
    run:
        from Bio import Phylo
        T = Phylo.read(input.tree, "newick")
        targets = [
            c for c in T.get_nonterminals(order="level")
            if c is not T.root
            and c.branch_length is not None
            and c.branch_length <= params.threshold
        ]
        for clade in reversed(targets):
            T.collapse(clade)
        print(f"Collapsed {len(targets)} zero-length internal branches into polytomies")
        Phylo.write(T, output.tree, "newick")


rule reroot_tree:
    input:
        tree = "results/{species}/{build}/tree_raw_collapsed.nwk"
    output:
        tree = "results/{species}/{build}/tree_raw_rooted.nwk"
    params:
        strains = lambda w: config['reroot_tree'][f"{w.species}/{w.build}"]['strains'],
        remove_outgroup = lambda w: config['reroot_tree'][f"{w.species}/{w.build}"].get('remove_outgroup',False)
    run:
        from Bio import Phylo
        T = Phylo.read(input.tree, "newick")
        T.root_at_midpoint()
        strains = params.strains
        print("Rooting tree using the common ancestor of these strains as the outgroup:", strains)
        ca = T.common_ancestor(strains)
        T.root_with_outgroup(ca)
        if params.remove_outgroup:
            for strain in strains:
                T.prune(strain)
        Phylo.write(T, output.tree, "newick")


def tree_for_refine(wildcards):
    """Typically returns the newick tree from rule tree (augur tree)
    but some builds may us a different / additional rule to (e.g.)
    reroot the tree.
    """
    if config.get('reroot_tree', {}).get(f"{wildcards.species}/{wildcards.build}", False):
        return f"results/{wildcards.species}/{wildcards.build}/tree_raw_rooted.nwk",
    return f"results/{wildcards.species}/{wildcards.build}/tree_raw_collapsed.nwk",


rule refine:
    """
    Refining tree
      - estimate timetree
      - use {params.coalescent} coalescent timescale
      - estimate {params.date_inference} node dates
    """
    input:
        tree = tree_for_refine,
        alignment = alignment_for_tree,
        metadata = "results/{species}/{build}/metadata.tsv",
        keep_ids = "results/{species}/{build}/keep_ids.txt",
    output:
        tree = "results/{species}/{build}/tree.nwk",
        node_data = "results/{species}/{build}/branch_lengths.json"
    params:
        args = lambda w: config['refine'][f"{w.species}/{w.build}"],
    benchmark:
        "benchmarks/{species}/{build}/refine.txt"
    log:
        "logs/{species}/{build}/refine.txt"
    shell:
        r"""
        exec &> >(tee {log:q})

        augur refine \
            --tree {input.tree:q} \
            --alignment {input.alignment:q} \
            --metadata {input.metadata:q} \
            --output-tree {output.tree:q} \
            --output-node-data {output.node_data:q} \
            --keep-ids {input.keep_ids:q} \
            --seed 0 \
            {params.args}
        """

def _graft_builds():
    """Build pairs whose tree_raw.nwk is produced by grafting rather than by `augur tree`"""
    return list(config.get('graft', {}).keys())

def _graft_wildcard_pattern(index):
    """Regex matching only the {species} (index 0) or {build} (index 1) of a grafted build.
    Falls back to a pattern which cannot match when no build uses grafting.
    """
    values = sorted({pair.split('/')[index] for pair in _graft_builds()})
    return "|".join(values) if values else r"(?!)"

def _graft_source(wildcards, key):
    return config['graft'][f"{wildcards.species}/{wildcards.build}"][key]

ruleorder: graft > tree

rule graft:
    """Splice a donor build's topology into a backbone build's tree.

    The result replaces `augur tree` for the grafted build; everything
    downstream (collapse, refine, ancestral, export, ...) is unchanged.

    Both source builds name their internal nodes NODE_xxxx, so the donor's
    names are prefixed to keep node data (which is keyed by node name) from
    being mixed between unrelated nodes of the two trees.
    """
    input:
        backbone = lambda w: f"results/{_graft_source(w, 'backbone')}/tree.nwk",
        outbreak = lambda w: f"results/{_graft_source(w, 'outbreak')}/tree.nwk",
        metadata = "results/{species}/{build}/metadata.tsv",
    output:
        tree = "results/{species}/{build}/tree_raw.nwk",
    params:
        script = os.path.join(workflow.basedir, "scripts", "graft_outbreak_tree.py"),
        prefix = lambda w: config['graft'][f"{w.species}/{w.build}"].get('donor_node_prefix', 'OB_'),
    wildcard_constraints:
        species = _graft_wildcard_pattern(0),
        build = _graft_wildcard_pattern(1),
    log:
        "logs/{species}/{build}/graft.txt"
    shell:
        r"""
        exec &> >(tee {log:q})

        python3 {params.script} \
            --backbone-tree {input.backbone:q} \
            --outbreak-tree {input.outbreak:q} \
            --metadata {input.metadata:q} \
            --prefix {params.prefix:q} \
            --output {output.tree:q}
        """
