import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def ingressosgrad_raw_data(ingressosgrad_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        WITH IngressosGrad as (
        SELECT
        p.codpes,
        c.codclg,
        c.codcur,
        ps.sexpes,
        ps.dtanas,
        ps.sglest,
        p.codpgm,
        p.tiping,
        p.tipencpgm,
        p.dtaing,
        p.clsing,
        p.stapgm,
        p.sglacaafm,
        c.nomcur,
        h.codhab,
        h.dtaini,
        h.clsdtbalutur,
        h.dtafim,
        h.tipenchab,
        a.nomhab,
        ROW_NUMBER() OVER(PARTITION BY p.codpes ORDER BY p.codpgm  DESC) AS rn
        FROM PROGRAMAGR AS p
        JOIN HABILPROGGR AS h ON (p.codpes = h.codpes AND p.codpgm = h.codpgm)
        JOIN CURSOGR AS c ON (h.codcur = c.codcur)
        JOIN HABILITACAOGR as a ON (h.codhab = a.codhab AND c.codcur = a.codcur)
        JOIN PESSOA ps ON (p.codpes = ps.codpes)
        WHERE c.codclg = 14)

        SELECT i.*
        FROM IngressosGrad i
        WHERE i.rn = 1
        ORDER BY i.codpes
    """
    df = pd.read_sql(query, con=ingressosgrad_replicado_db.get_engine())
    return df


@dg.asset(kinds={"python", "pandas"})
def ingressosgrad_obfuscated(
    ingressosgrad_raw_data: pd.DataFrame, ingressosgrad_obfuscator: ObfuscatorResource
) -> pd.DataFrame:
    df = ingressosgrad_raw_data.copy()
    df["codpes"] = df["codpes"].apply(ingressosgrad_obfuscator.obfuscate)
    return df


@dg.asset(kinds={"pandas", "mysql"})
def ingressosgrad_persisted_data(
    ingressosgrad_obfuscated: pd.DataFrame, ingressosgrad_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = ingressosgrad_mysql_con.get_engine()
    ingressosgrad_obfuscated.to_sql("ingressos_gr", con=con, if_exists="replace", index=False)
    return ingressosgrad_obfuscated
