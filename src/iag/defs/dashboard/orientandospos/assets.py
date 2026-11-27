import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.resources import LocalsApiResource, PessoasResource


POSITION_MAPPING = {
    "DD": "Aluno de Doutorado Direto",
    "DO": "Aluno de Doutorado",
    "ME": "Aluno de Mestrado",
}


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def orientandospos_raw_data(orientandospos_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        WITH ALUNOSPOSATIVOS AS (
        SELECT
        pessoa.codpes,
        pessoa.nompes,
        pessoa.sexpes,
        emailpessoa.codema,
        programa.nivpgm,
        programa.numseqpgm,
        programa.dtalimpgm,
        nomecurso.nomcur,
        orientador_pessoa.dtainiort,
        orientador_pessoa.dtafimort,
        orientador_pessoa.tiport,
        orientador.nompes as orientador,
        ROW_NUMBER() OVER(PARTITION BY pessoa.codpes ORDER BY programa.numseqpgm  DESC) AS rn
        FROM ALUNOPOS alunopos
        INNER JOIN PESSOA AS pessoa ON pessoa.codpes = alunopos.codpes
        INNER JOIN EMAILPESSOA AS emailpessoa ON emailpessoa.codpes = alunopos.codpes AND emailpessoa.stamtr = 'S'
        INNER JOIN AGPROGRAMA AS programa ON programa.codpes = alunopos.codpes
        INNER JOIN AREA AS area ON area.codare = programa.codare
        INNER JOIN CURSO AS curso ON curso.codcur = area.codcur
        INNER JOIN NOMECURSO AS nomecurso ON nomecurso.codcur = curso.codcur
        INNER JOIN R39PGMORIDOC orientador_pessoa ON orientador_pessoa.codpespgm = alunopos.codpes AND orientador_pessoa.dtafimort IS NULL AND orientador_pessoa.tiport = 'ORI'
        INNER JOIN PESSOA AS orientador ON orientador.codpes = orientador_pessoa.codpes
        WHERE
        curso.codclg = 14
        )
        SELECT
        a.*
        FROM ALUNOSPOSATIVOS  a
        WHERE
        a.rn = 1
        and a.codpes IN (SELECT DISTINCT l.codpes FROM LOCALIZAPESSOA l WHERE l.tipvin = 'ALUNOPOS')
        order by a.nompes
    """
    df = pd.read_sql(query, con=orientandospos_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def orientandospos_with_locals(
    orientandospos_locals_api: LocalsApiResource, orientandospos_raw_data: pd.DataFrame
) -> pd.DataFrame:
    locals_df = orientandospos_locals_api.get_locals()
    df = orientandospos_raw_data.merge(locals_df, on="codpes", how="left")
    return df


@dg.asset(
    kinds={"python", "pandas"},
    ins={"lattes_data": dg.AssetIn(key="lattes_link_dataframe")},
)
def orientandospos_with_lattes(
    lattes_data: pd.DataFrame, orientandospos_with_locals: pd.DataFrame
) -> pd.DataFrame:
    df = orientandospos_with_locals.merge(lattes_data, on="codpes", how="left")
    return df


@dg.asset(kinds={"python", "pandas"})
def orientandospos_current(orientandospos_with_lattes: pd.DataFrame) -> pd.DataFrame:
    df = orientandospos_with_lattes.copy()
    current_df = df[(df["tiport"] == "ORI") & (df["dtafimort"].isna())]
    return current_df


@dg.asset(kinds={"python", "pandas"})
def orientandospos_with_position(
    orientandospos_resources: PessoasResource, orientandospos_current: pd.DataFrame
) -> pd.DataFrame:
    df = orientandospos_current.copy()
    df["position"] = df["nivpgm"].map(POSITION_MAPPING)
    for index, row in df.iterrows():
        if row["sexpes"] == "F":
            df.at[index, "position"] = orientandospos_resources.set_gender(row["position"])
    return df


@dg.asset(kinds={"python", "pandas"})
def orientandospos_last_numseqpgm(orientandospos_with_position: pd.DataFrame) -> pd.DataFrame:
    df = orientandospos_with_position.copy()
    indexes = df.groupby("codpes")["numseqpgm"].idxmin()
    return df.loc[indexes]


@dg.asset(kinds={"pandas", "mysql"})
def orientandospos_raw_persisted_data(
    orientandospos_last_numseqpgm: pd.DataFrame, orientandospos_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = orientandospos_mysql_con.get_engine()
    orientandospos_last_numseqpgm.to_sql("alunos_pos_info_raw", con=con, if_exists="replace", index=False)
    return orientandospos_last_numseqpgm


@dg.asset(kinds={"python", "pandas"})
def orientandospos_obfuscated(
    orientandospos_last_numseqpgm: pd.DataFrame, orientandospos_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = orientandospos_last_numseqpgm.copy()
    df["codpes"] = df["codpes"].apply(orientandospos_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"pandas", "mysql"})
def orientandospos_persisted_data(
    orientandospos_obfuscated: pd.DataFrame, orientandospos_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = orientandospos_mysql_con.get_engine()
    orientandospos_obfuscated.to_sql("alunos_pos_info", con=con, if_exists="replace", index=False)
    return orientandospos_obfuscated
