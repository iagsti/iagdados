import dagster as dg


from . import assets

historicograd_job = dg.define_asset_job(
    name="historicograd_job",
    selection=[
        assets.historicograd_raw_data,
        assets.historicograd_obfuscated,
        assets.historicograd_with_periodo,
        assets.historicograd_persisted_data,
    ],
)
