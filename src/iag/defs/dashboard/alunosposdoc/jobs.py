import dagster as dg


from . import assets

alunosposdoc_job = dg.define_asset_job(
    name="alunosposdoc_job",
    selection=[
        assets.alunosposdoc_raw_data,
        assets.alunosposdoc_with_locals,
        assets.alunosposdoc_with_lattes,
        assets.alunosposdoc_with_nomfnc,
        assets.alunosposdoc_raw_persisted_data,
        assets.alunosposdoc_obfuscated,
        assets.alunosposdoc_persisted_data,
    ],
)
