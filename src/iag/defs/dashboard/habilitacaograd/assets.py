import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def habilitacaograd_raw_data(habilitacaograd_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        h.*,
        habil.nomhab
        FROM HABILPROGGR h
        INNER JOIN HABILITACAOGR habil ON habil.codcur = h.codcur AND habil.codhab = h.codhab
        WHERE h.codcur like '14%'
    """
    df = pd.read_sql(query, con=habilitacaograd_replicado_db.get_engine())
    df = df.drop(columns=["timestamp"])
    return df


@dg.asset(kinds={"python", "pandas"})
def habilitacaograd_obfuscated(
    habilitacaograd_raw_data: pd.DataFrame, habilitacaograd_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = habilitacaograd_raw_data.copy()
    df["codpes"] = df["codpes"].apply(habilitacaograd_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"pandas", "mysql"})
def habilitacaograd_persisted_data(
    habilitacaograd_obfuscated: pd.DataFrame, habilitacaograd_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = habilitacaograd_mysql_con.get_engine()
    habilitacaograd_obfuscated.to_sql("habilitacao_grad", con=con, if_exists="replace", index=False)
    return habilitacaograd_obfuscated
