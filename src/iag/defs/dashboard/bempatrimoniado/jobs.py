import dagster as dg


from . import assets

bempatrimoniado_job = dg.define_asset_job(
    name="bempatrimoniado_job",
    selection=[
        assets.localusp_raw_data,
        assets.localusp_persisted_data,
        assets.bempatrimoniado_raw_data,
        assets.bempatrimoniado_raw_persisted_data,
        assets.bempatrimoniado_cleaned,
        assets.bempatrimoniado_unified_deptos,
        assets.bempatrimoniado_persisted_data,
        assets.bempatrimoniado_with_local,
        assets.computadores,
        assets.computadores_persisted_data,
        assets.computadores_labs,
        assets.computadores_labs_persisted_data,
    ],
)
