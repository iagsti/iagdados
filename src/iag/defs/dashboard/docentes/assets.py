import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.asset(
    kinds={"python", "pandas"},
    ins={"pessoasinfo": dg.AssetIn(key="pessoasinfo_exceptions_aplyed")},
)
def docentes_filtered(pessoasinfo: pd.DataFrame) -> pd.DataFrame:
    df = pessoasinfo.copy()
    df["tipvin"] = df["tipvin"].str.strip()
    df["tipfnc"] = df["tipfnc"].str.strip()
    df["sitatl"] = df["sitatl"].str.strip()
    docentes_df = df[(df["tipvin"] == "SERVIDOR") & (df["tipfnc"] == "Docente")]
    return docentes_df


@dg.asset(kinds={"python", "pandas"})
def docentes_obfuscated(
    docentes_filtered: pd.DataFrame, docentes_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = docentes_filtered.copy()
    df["codpes"] = df["codpes"].apply(docentes_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"pandas", "mysql"})
def docentes_persisted_data(
    docentes_obfuscated: pd.DataFrame, docentes_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = docentes_mysql_con.get_engine()
    docentes_obfuscated.to_sql("docentes", con=con, if_exists="replace", index=False)
    return docentes_obfuscated
