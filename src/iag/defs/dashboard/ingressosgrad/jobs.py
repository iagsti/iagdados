import dagster as dg


from . import assets

ingressosgrad_job = dg.define_asset_job(
    name="ingressosgrad_job",
    selection=[
        assets.ingressosgrad_raw_data,
        assets.ingressosgrad_obfuscated,
        assets.ingressosgrad_persisted_data,
    ],
)
