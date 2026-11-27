import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.resources import PessoasResource


POSITION_MAPPING = {
    "DD": "Aluno de Doutorado Direto",
    "DO": "Aluno de Doutorado",
    "ME": "Aluno de Mestrado",
}


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def egressos_raw_data(egressos_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        pessoa.codpes,
        pessoa.nompes,
        pessoa.sexpes,
        emailpessoa.codema,
        programa.nivpgm,
        programa.numseqpgm,
        programa.dtalimpgm,
        nomecurso.nomcur,
        orientador_pessoa.tiport,
        orientador.nompes as orientador,
        orientador_pessoa.staortepf,
        orientador_pessoa.dtainiort,
        orientador_pessoa.dtafimort
        FROM ALUNOPOS alunopos
        INNER JOIN PESSOA AS pessoa ON pessoa.codpes = alunopos.codpes
        INNER JOIN EMAILPESSOA AS emailpessoa ON emailpessoa.codpes = alunopos.codpes AND emailpessoa.stamtr = 'S'
        INNER JOIN AGPROGRAMA AS programa ON programa.codpes = alunopos.codpes
        INNER JOIN AREA AS area ON area.codare = programa.codare
        INNER JOIN CURSO AS curso ON curso.codcur = area.codcur
        INNER JOIN NOMECURSO AS nomecurso ON nomecurso.codcur = curso.codcur
        INNER JOIN R39PGMORIDOC orientador_pessoa ON orientador_pessoa.codpespgm = alunopos.codpes
        INNER JOIN PESSOA AS orientador ON orientador.codpes = orientador_pessoa.codpes
        WHERE programa.dtalimpgm < CAST(GETDATE() AS DATE) AND curso.codclg = 14 AND orientador_pessoa.tiport = 'ORI'
        ORDER BY pessoa.nompes
    """
    df = pd.read_sql(query, con=egressos_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def egressos_deduplicated(egressos_raw_data: pd.DataFrame) -> pd.DataFrame:
    df = egressos_raw_data.copy()
    df["dtainiort_dt"] = pd.to_datetime(df["dtainiort"])
    df = df.loc[df.groupby(["nompes", "nivpgm"])["dtainiort_dt"].idxmax()]
    df = df.drop(columns=["dtainiort_dt"])
    return df


@dg.asset(kinds={"python", "pandas"})
def egressos_obfuscated(
    egressos_deduplicated: pd.DataFrame, egressos_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = egressos_deduplicated.copy()
    df["codpes"] = df["codpes"].apply(egressos_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"python", "pandas"})
def egressos_with_position(
    egressos_resources: PessoasResource, egressos_obfuscated: pd.DataFrame
) -> pd.DataFrame:
    df = egressos_obfuscated.copy()
    df["position"] = df["nivpgm"].map(POSITION_MAPPING)
    for index, row in df.iterrows():
        if row["sexpes"] == "F":
            df.at[index, "position"] = egressos_resources.set_gender(row["position"])
    return df


@dg.asset(kinds={"pandas", "mysql"})
def egressos_persisted_data(
    egressos_with_position: pd.DataFrame, egressos_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = egressos_mysql_con.get_engine()
    egressos_with_position.to_sql("egressos", con=con, if_exists="replace", index=False)
    return egressos_with_position
