import dagster as dg


from . import assets

docentes_job = dg.define_asset_job(
    name="docentes_job",
    selection=[
        assets.docentes_filtered,
        assets.docentes_obfuscated,
        assets.docentes_persisted_data,
    ],
)
