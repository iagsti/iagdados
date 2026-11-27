import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def historicograd_raw_data(historicograd_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        h.codpes,
        h.codtur,
        hab.codcur,
        p.codpgm,
        h.coddis,
        d.nomdis,
        d.verdis,
        h.stamtr,
        h.rstfim,
        d.creaul,
        d.cretrb,
        h.notfim,
        h.notfim2,
        lp.codundclg
        FROM HISTESCOLARGR h
        JOIN DISCIPLINAGR d ON (h.verdis = d.verdis AND h.coddis = d.coddis)
        JOIN PROGRAMAGR p ON p.codpes = h.codpes AND p.codpgm = h.codpgm
        JOIN HABILPROGGR hab ON hab.codpes = p.codpes AND hab.codpgm = p.codpgm
        JOIN LOCALIZAPESSOA lp ON lp.codpes = h.codpes
        ORDER BY p.codpes, h.codtur
    """
    df = pd.read_sql(query, con=historicograd_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def historicograd_obfuscated(
    historicograd_raw_data: pd.DataFrame, historicograd_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = historicograd_raw_data.copy()
    df["codpes"] = df["codpes"].apply(historicograd_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"python", "pandas"})
def historicograd_with_periodo(historicograd_obfuscated: pd.DataFrame) -> pd.DataFrame:
    df = historicograd_obfuscated.copy()
    df["ano_curso"] = df["codtur"].str[:4]
    df["semestre"] = df["codtur"].str[4:5]
    df["turma"] = df["codtur"].str[5:7]
    return df


@dg.asset(kinds={"pandas", "mysql"})
def historicograd_persisted_data(
    historicograd_with_periodo: pd.DataFrame, historicograd_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = historicograd_mysql_con.get_engine()
    historicograd_with_periodo.to_sql("historico_aluno_grad", con=con, if_exists="replace", index=False)
    return historicograd_with_periodo
