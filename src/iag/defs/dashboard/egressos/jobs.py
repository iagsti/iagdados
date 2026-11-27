import dagster as dg


from . import assets

egressos_job = dg.define_asset_job(
    name="egressos_job",
    selection=[
        assets.egressos_raw_data,
        assets.egressos_deduplicated,
        assets.egressos_obfuscated,
        assets.egressos_with_position,
        assets.egressos_persisted_data,
    ],
)
