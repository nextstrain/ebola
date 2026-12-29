
def _uses_sampling_year(wildcards):
    return bool(config['sampling_year_coloring'].get(f"{wildcards.species}/{wildcards.build}"))

def node_data_files(wildcards):
    build_pair = f"{wildcards.species}/{wildcards.build}"
    files = []

    # `augur refine` branch lengths JSON depends on if ADAR edits were removed
    files.append(
        f"results/{wildcards.species}/{wildcards.build}/branch_lengths_after_adar_stripped.json" \
        if adar_enabled(wildcards) \
        else f"results/{wildcards.species}/{wildcards.build}/branch_lengths.json"
    )
    
    if config['ancestral'].get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/muts.json")
    if config['traits'].get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/traits.json")
    if _uses_sampling_year(wildcards):
        files.append(f"results/{wildcards.species}/{wildcards.build}/sampling-year.json")
    if config['count_mutations'].get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/muts-counts.json")
    if config['label_outbreaks'].get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/outbreaks.json")
    if config.get('lineages', {}).get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/lineages.json")
    if config.get('translate', {}).get(build_pair, False):
        files.append(f"results/{wildcards.species}/{wildcards.build}/aa_muts.json")

    if adar_enabled(wildcards):
        files.append(f"results/{wildcards.species}/{wildcards.build}/adar_edits.json")

    # TODO: allow a way for configs to define custom rules which produce node-data JSONs
    # and have this function return the JSONs so the custom rule becomes part of the DAG
    #
    # if config.get['export'][build_pair].get('additional_node_data_jsons', False):
    #     raise Error("NOT YET IMPLEMENTED")

    return files


def _warning(wildcards):
    """
    Returns a list of arguments to be supplied to `augur export v2` for the warning text.
    A config-specified 'warning' key is expected to be a markdown string.
    A config-specified 'warning_file' key is expected to be a markdown file and the file
    is resolved (and thus must exist).
    The 'warning' key takes precidence.
    """
    block = config['export'][f"{wildcards.species}/{wildcards.build}"]
    if warning:=block.get('warning'):
        return ['--warning', warning]
    if warning_file:=block.get('warning_file'):
        return ['--warning', resolve_config_path(warning_file)({})]
    return []


def _description(wildcards):
    """
    Returns a list of arguments to be supplied to `augur export v2` for the description text.
    A config-specified 'description' key is expected to be a markdown file and the file
    is resolved (and thus must exist).
    """
    if fname:=config['export'][f"{wildcards.species}/{wildcards.build}"].get('description'):
        return ['--description', resolve_config_path(fname)({})]
    return []

def _colors(wildcards):
    """
    Returns the path to the colors TSV for `augur export v2`: either a custom,
    per-dataset colors file (if defined in config) or the per-build colors TSV
    generated from defaults/color_ordering.tsv.
    """
    if fname:=config['export'][f"{wildcards.species}/{wildcards.build}"].get('colors'):
        return resolve_config_path(fname)(wildcards)
    return f"results/{wildcards.species}/{wildcards.build}/colors.tsv"


def default_lat_longs(wildcards):
    """
    The base lat-longs TSV. For bdbv this is the extended file (produced by
    `process_bdbv_locations`) which adds the generated location_reconstructed
    and location_epicenter entries; otherwise it's the shared defaults file.
    """
    if wildcards.species == 'bdbv':
        return f"results/{wildcards.species}/lat_longs_extended.tsv"
    return os.path.join(workflow.basedir, 'defaults', 'lat_longs.tsv')

def lat_longs_for_export(wildcards):
    if config['export'][f"{wildcards.species}/{wildcards.build}"].get('lat_longs'):
        return f"results/{wildcards.species}/{wildcards.build}/lat_longs.tsv"
    else:
        return default_lat_longs(wildcards)


rule concatenate_lat_longs:
    """Config defined lat_longs TSV will be joined with the default lat_longs file if specified"""
    input:
        base = default_lat_longs,
        user = lambda w: config['export'][f"{w.species}/{w.build}"]['lat_longs'], # relative to analysis directory
    output:
        lat_longs = "results/{species}/{build}/lat_longs.tsv",
    shell:
        """cat {input.base} {input.user} > {output.lat_longs}"""

def _auspice_configs(wildcards):
    """returns a list of JSON files for consumption by `augur export v2`. If the config defines
    'auspice_config_overlay' then this config section is written into its own config JSON
    and that file is part of the returned list of files.
    """
    build = config['export'][f"{wildcards.species}/{wildcards.build}"]
    jsons = [
        resolve_config_path(build['auspice_config'])({}),
    ]
    if _uses_sampling_year(wildcards):
        jsons.append(f"results/{wildcards.species}/{wildcards.build}/sampling-year.config.json")
    if overlay:=build.get('auspice_config_overlay'):
        if not isinstance(overlay, dict):
            raise InvalidConfigError(f"config.export.<build_pair>.auspice_config_overlay must be a dictionary; use auspice_config to provide the base JSON")
        import json
        fname = f"results/{wildcards.species}/{wildcards.build}/auspice_config_overlay.json"
        with open(fname, 'w') as fh:
            json.dump(overlay, fh, indent=2)
        jsons.append(fname)
    return jsons


def default_color_ordering(wildcards):
    """
    The base color-ordering TSV. For bdbv this is the extended file (produced by
    `process_bdbv_locations`) which adds the generated location_reconstructed
    and location_epicenter entries; otherwise it's the shared defaults file.
    """
    tsvs = []
    
    if wildcards.species == 'bdbv':
        tsvs.append(f"results/{wildcards.species}/color_ordering_extended.tsv")
    else:
        tsvs.append(resolve_config_path("defaults/color_ordering.tsv")(wildcards))

    if wildcards.species == 'bdbv' and wildcards.build == 'drc-uganda-2026':
        tsvs.append(f"results/{wildcards.species}/{wildcards.build}/lineage_color_ordering.tsv",)
    
    return tsvs

rule colors:
    """Generate colors from geographic ordering"""
    input:
        ordering = default_color_ordering,
        color_schemes = resolve_config_path("defaults/color_schemes.tsv"),
        metadata = "results/{species}/{build}/metadata.tsv",
    output:
        colors = "results/{species}/{build}/colors.tsv",
    params:
        script = os.path.join(workflow.basedir, "scripts", "assign-colors.py"),
    benchmark:
        "benchmarks/{species}/{build}/colors.txt"
    log:
        "logs/{species}/{build}/colors.txt"
    shell:
        r"""
        exec &> >(tee {log:q})

        python3 {params.script:q} \
            --ordering {input.ordering:q} \
            --color-schemes {input.color_schemes:q} \
            --metadata {input.metadata:q} \
            --output {output.colors:q}
        """


rule export:
    """Exporting data files for for auspice"""
    input:
        tree = lambda wildcards: \
            f"results/{wildcards.species}/{wildcards.build}/tree-adar-stripped.nwk" \
            if adar_enabled(wildcards) \
            else f"results/{wildcards.species}/{wildcards.build}/tree.nwk",
        metadata = "results/{species}/{build}/metadata.tsv",
        node_data_jsons = node_data_files,
        lat_longs = lat_longs_for_export,
        auspice_config = _auspice_configs,
        colors = _colors,
    output:
        auspice_json = "auspice/ebola_{species}_{build}.json" # TODO XXX remap name to match URLs?
    params:
        warning = _warning,
        description = _description,
    benchmark:
        "benchmarks/{species}/{build}/export.txt"
    log:
        "logs/{species}/{build}/export.txt"
    shell:
        r"""
        exec &> >(tee {log:q})

        augur export v2 \
            --auspice-config {input.auspice_config:q} \
            --tree {input.tree:q} \
            --metadata {input.metadata:q} \
            --node-data {input.node_data_jsons:q} \
            --lat-longs {input.lat_longs:q} \
            --include-root-sequence-inline \
            --colors {input.colors:q} \
            {params.warning:q} \
            {params.description:q} \
            --output {output.auspice_json:q}
        """
