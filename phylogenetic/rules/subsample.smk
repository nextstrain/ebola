from augur.subsample import get_referenced_files

rule process_bdbv_locations:
    input:
        metadata = "results/{species}/metadata_extended.tsv",
        lat_longs = os.path.join(workflow.basedir, 'defaults', 'lat_longs.tsv'),
        color_ordering = resolve_config_path("defaults/color_ordering.tsv"),
    output:
        metadata = "results/{species}/metadata_extended_updated_geo.tsv",
        lat_longs = "results/{species}/lat_longs_extended.tsv",
        color_ordering = "results/{species}/color_ordering_extended.tsv",
    log:
        log_file = "logs/{species}/process_locations.txt"
    params:
        script = os.path.join(workflow.basedir, "scripts", "process-bdbv-locations.py"),
    shell:
        r"""
        python3 {params.script:q} \
            --metadata {input.metadata:q} \
            --lat-longs {input.lat_longs:q} \
            --color-ordering {input.color_ordering:q} \
            --output {output.metadata:q} \
            --output-lat-longs {output.lat_longs:q} \
            --output-color-ordering {output.color_ordering:q} \
            --log {log.log_file:q}
        """

rule subsample:
    input:
        config = "results/{species}/{build}/subsample_config.yaml",
        sequences = "results/{species}/alignment.fasta",
        metadata = lambda w: f"results/{w.species}/metadata_extended.tsv" \
            if w.species!='bdbv' \
            else f"results/{w.species}/metadata_extended_updated_geo.tsv" ,
        # note: get_referenced_files will use the env variable AUGUR_SEARCH_PATHS
        referenced_files = lambda w: get_referenced_files(f"results/{w.species}/{w.build}/subsample_config.yaml")
    output:
        sequences = "results/{species}/{build}/subsampled.fasta",
        metadata = "results/{species}/{build}/metadata.tsv",
        full_log = "logs/{species}/{build}/subsample-per-strain.tsv"
    log:
        "logs/{species}/{build}/subsample.txt",
    benchmark:
        "benchmarks/{species}/{build}/subsample.txt",
    shell:
        r"""
        exec &> >(tee {log:q})

        augur subsample \
            --config {input.config} \
            --sequences {input.sequences} \
            --metadata {input.metadata} \
            --output-sequences {output.sequences} \
            --output-metadata {output.metadata} \
            --seed 0 \
            --output-log {output.full_log}
        """


def subsample_include_files(wildcards):
    """
    All `include` files referenced in the build's subsample config
    (under `defaults` and every entry in `samples`), resolved via AUGUR_SEARCH_PATHS
    """
    subsample_config = config["subsample"][f"{wildcards.species}/{wildcards.build}"]
    sections = [subsample_config.get("defaults", {}), *subsample_config.get("samples", {}).values()]
    paths = []
    for section in sections:
        files = section.get("include", [])
        paths.extend([files] if isinstance(files, str) else files)
    return [resolve_config_path(p)(wildcards) for p in dict.fromkeys(paths)]


rule keep_ids:
    """
    Combine the subsample include files so the force-included strains can be
    protected from clock filtering in `augur refine` via `--keep-ids`
    """
    input:
        include_files = subsample_include_files,
    output:
        keep_ids = "results/{species}/{build}/keep_ids.txt",
    shell:
        r"""
        # awk (unlike cat) adds a missing trailing newline to each file
        awk 1 /dev/null {input.include_files:q} > {output.keep_ids:q}
        """