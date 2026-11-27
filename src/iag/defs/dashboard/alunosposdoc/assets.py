import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.resources import LocalsApiResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def alunosposdoc_raw_data(alunosposdoc_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        DISTINCT
        projeto.staatlprj,
        pessoa_pd.codpes pdcodpes,
        pessoa_pd.nompes pdaluno,
        pessoa_pd.sexpes pdsexpes,
        email.codema,
        pessoa_sup.nompes supervisor,
        setor.nomset
        FROM PDPROJETO projeto
        INNER JOIN PDPROJETOSUPERVISOR supervisor ON supervisor.codprj = projeto.codprj AND supervisor.anoprj = projeto.anoprj
        INNER JOIN PESSOA as pessoa_sup ON pessoa_sup.codpes = supervisor.codpesspv
        INNER JOIN PESSOA as pessoa_pd ON pessoa_pd.codpes = projeto.codpes_pd
        INNER JOIN EMAILPESSOA as email ON email.codpes = pessoa_pd.codpes AND email.stamtr = 'S'
        INNER JOIN SETOR as setor ON setor.codset = projeto.codsetprj
        INNER JOIN VINCULOPESSOAUSP vinculo ON vinculo.codpes = pessoa_pd.codpes
        WHERE  vinculo.sitatl = 'A' AND projeto.staatlprj = 'Ativo'
        ORDER BY pessoa_pd.nompes
    """
    df = pd.read_sql(query, con=alunosposdoc_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def alunosposdoc_with_locals(
    alunosposdoc_locals_api: LocalsApiResource, alunosposdoc_raw_data: pd.DataFrame
) -> pd.DataFrame:
    locals_df = alunosposdoc_locals_api.get_locals()
    df = alunosposdoc_raw_data.merge(locals_df, left_on="pdcodpes", right_on="codpes", how="left")
    return df


@dg.asset(
    kinds={"python", "pandas"},
    ins={"lattes_data": dg.AssetIn(key="lattes_link_dataframe")},
)
def alunosposdoc_with_lattes(
    lattes_data: pd.DataFrame, alunosposdoc_with_locals: pd.DataFrame
) -> pd.DataFrame:
    df = alunosposdoc_with_locals.merge(lattes_data, left_on="pdcodpes", right_on="codpes", how="left")
    return df


@dg.asset(kinds={"python", "pandas"})
def alunosposdoc_with_nomfnc(alunosposdoc_with_lattes: pd.DataFrame) -> pd.DataFrame:
    nomfnc_mapping = {"F": "Pós-Doutoranda"}
    df = alunosposdoc_with_lattes.copy()
    df["nomfnc"] = df["pdsexpes"].apply(lambda x: nomfnc_mapping.get(x, "Pós-Doutorando"))
    return df


@dg.asset(kinds={"pandas", "mysql"})
def alunosposdoc_raw_persisted_data(
    alunosposdoc_with_nomfnc: pd.DataFrame, alunosposdoc_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = alunosposdoc_mysql_con.get_engine()
    alunosposdoc_with_nomfnc.to_sql("alunos_posdoc_raw", con=con, if_exists="replace", index=False)
    return alunosposdoc_with_nomfnc


@dg.asset(kinds={"python", "pandas"})
def alunosposdoc_obfuscated(
    alunosposdoc_with_nomfnc: pd.DataFrame, alunosposdoc_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = alunosposdoc_with_nomfnc.copy()
    df["pdcodpes"] = df["pdcodpes"].apply(alunosposdoc_obfuscator.obfuscate)
    df = df.drop(columns=["codpes_x", "codpes_y"])
    return df


@dg.asset(kinds={"pandas", "mysql"})
def alunosposdoc_persisted_data(
    alunosposdoc_obfuscated: pd.DataFrame, alunosposdoc_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = alunosposdoc_mysql_con.get_engine()
    alunosposdoc_obfuscated.to_sql("alunos_posdoc", con=con, if_exists="replace", index=False)
    return alunosposdoc_obfuscated
