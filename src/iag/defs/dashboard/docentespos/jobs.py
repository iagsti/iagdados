import dagster as dg


from . import assets

docentespos_job = dg.define_asset_job(
    name="docentespos_job",
    selection=[
        assets.docentespos_raw_data,
        assets.docentespos_filtered,
        assets.docentespos_with_locals,
        assets.docentespos_with_lattes,
        assets.docentespos_with_sites,
        assets.docentespos_obfuscated,
        assets.docentespos_persisted_data,
    ],
)
