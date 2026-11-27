from datetime import date

import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.resources import LocalsApiResource, PessoasResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def docentespos_raw_data(docentespos_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        l.codpes,
        l.nompes,
        l.codema,
        l.numfaxfmt,
        l.tipvin,
        l.tipvinext,
        l.nomset,
        l.sitatl,
        rc.nivare,
        rc.dtavalini,
        rc.dtavalfim,
        rc.codare
        FROM LOCALIZAPESSOA l
        LEFT JOIN R25CRECREDOC rc ON rc.codpes = l.codpes
        WHERE l.codundclg = 14
    """
    df = pd.read_sql(query, con=docentespos_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def docentespos_filtered(docentespos_raw_data: pd.DataFrame) -> pd.DataFrame:
    df = docentespos_raw_data.copy()
    current_date = date.today()
    dtavalfim = pd.to_datetime(df["dtavalfim"])
    docentes_df = df[
        (df["tipvin"].str.contains("SERVIDOR", na=False))
        & (df["tipvinext"].str.contains("Docente", na=False))
        & ((dtavalfim.dt.date >= current_date) | (dtavalfim.isna()))
    ]
    return docentes_df


@dg.asset(kinds={"python", "pandas"})
def docentespos_with_locals(
    docentespos_locals_api: LocalsApiResource, docentespos_filtered: pd.DataFrame
) -> pd.DataFrame:
    locals_df = docentespos_locals_api.get_locals()
    df = docentespos_filtered.merge(locals_df, on="codpes", how="left")
    return df


@dg.asset(
    kinds={"python", "pandas"},
    ins={"lattes_data": dg.AssetIn(key="lattes_link_dataframe")},
)
def docentespos_with_lattes(
    lattes_data: pd.DataFrame, docentespos_with_locals: pd.DataFrame
) -> pd.DataFrame:
    df = docentespos_with_locals.merge(lattes_data, on="codpes", how="left")
    return df


@dg.asset(kinds={"python", "pandas"})
def docentespos_with_sites(
    docentespos_resources: PessoasResource, docentespos_with_lattes: pd.DataFrame
) -> pd.DataFrame:
    sites_df = pd.DataFrame(docentespos_resources.get_sites())
    df = docentespos_with_lattes.merge(sites_df, on="codpes", how="left")
    return df


@dg.asset(kinds={"python", "pandas"})
def docentespos_obfuscated(
    docentespos_with_sites: pd.DataFrame, docentespos_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = docentespos_with_sites.copy()
    df["codpes"] = df["codpes"].apply(docentespos_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"pandas", "mysql"})
def docentespos_persisted_data(
    docentespos_obfuscated: pd.DataFrame, docentespos_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = docentespos_mysql_con.get_engine()
    docentespos_obfuscated.to_sql("docentes_pos_info", con=con, if_exists="replace", index=False)
    return docentespos_obfuscated
