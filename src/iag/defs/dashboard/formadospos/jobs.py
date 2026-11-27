import dagster as dg


from . import assets

formadospos_job = dg.define_asset_job(
    name="formadospos_job",
    selection=[
        assets.formadospos_raw_data,
        assets.formadospos_persisted_data,
    ],
)
