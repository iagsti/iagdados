import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def formadospos_raw_data(formadospos_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        COUNT(YEAR(v.dtahomtrbcpg)) formados,
        YEAR(v.dtahomtrbcpg) ano,
        v.nivpgm,
        n.nomcur
        FROM AGPROGRAMA v
        INNER JOIN LOCALIZAPESSOA l ON l.codpes = v.codpes
        INNER JOIN AREA a ON a.codare = v.codare
        INNER JOIN CURSO c ON c.codcur = a.codcur
        INNER JOIN NOMECURSO n ON n.codcur = c.codcur
        WHERE v.dtahomtrbcpg IS NOT NULL AND l.codundclg = 14
        GROUP BY n.nomcur, v.nivpgm, YEAR(v.dtahomtrbcpg)
        ORDER BY n.nomcur, v.nivpgm, YEAR(v.dtahomtrbcpg)
    """
    df = pd.read_sql(query, con=formadospos_replicado_db.get_engine())
    return df


@dg.asset(kinds={"pandas", "mysql"})
def formadospos_persisted_data(
    formadospos_raw_data: pd.DataFrame, formadospos_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = formadospos_mysql_con.get_engine()
    formadospos_raw_data.to_sql("formados_pos", con=con, if_exists="replace", index=False)
    return formadospos_raw_data
