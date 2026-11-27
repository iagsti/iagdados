import dagster as dg


from . import assets

habilitacaograd_job = dg.define_asset_job(
    name="habilitacaograd_job",
    selection=[
        assets.habilitacaograd_raw_data,
        assets.habilitacaograd_obfuscated,
        assets.habilitacaograd_persisted_data,
    ],
)
