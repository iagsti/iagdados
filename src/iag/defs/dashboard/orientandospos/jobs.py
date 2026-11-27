import dagster as dg


from . import assets

orientandospos_job = dg.define_asset_job(
    name="orientandospos_job",
    selection=[
        assets.orientandospos_raw_data,
        assets.orientandospos_with_locals,
        assets.orientandospos_with_lattes,
        assets.orientandospos_current,
        assets.orientandospos_with_position,
        assets.orientandospos_last_numseqpgm,
        assets.orientandospos_raw_persisted_data,
        assets.orientandospos_obfuscated,
        assets.orientandospos_persisted_data,
    ],
)
