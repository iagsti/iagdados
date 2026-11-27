import dagster as dg
import pandas as pd
from ...resources import SqlAlchemyResource


def get_similar_deptos():
    similar_deptos = [
        {"replace_depto": "IAG-DIR", "search_depto": "IAG-VICE"},
        {"replace_depto": "GTI", "search_depto": "SCINFOR-14"},
        {"replace_depto": "GTI", "search_depto": "SCINFOR"},
        {"replace_depto": "GTI", "search_depto": "INFO"},
        {"replace_depto": "ACA", "search_depto": "DEPTO - ACA"},
        {"replace_depto": "AGG", "search_depto": "DEPTO - AGG"},
        {"replace_depto": "AGA", "search_depto": "DEPTO - AGA"},
        {"replace_depto": "DVACAD", "search_depto": "ATAC"},
        {"replace_depto": "ATGE", "search_depto": "DVGES"},
        {"replace_depto": "OBAM", "search_depto": "OAM"},
        {"replace_depto": "OBAM", "search_depto": "OAM14"},
        {"replace_depto": "OBAM", "search_depto": "OBAM-14"},
        {"replace_depto": "PROALUNO", "search_depto": "PRO-ALUNO"},
        {"replace_depto": "ACA", "search_depto": "DEPTO-ACA"},
        {"replace_depto": "AGA", "search_depto": "DEPTO-AGA"},
        {"replace_depto": "AGG", "search_depto": "DEPTO-AGG"},
        {"replace_depto": "SVAQIPT", "search_depto": "SVBIBL"},
        {"replace_depto": "SVGRAD", "search_depto": "SVGRAD-14"},
        {"replace_depto": "SVGRAD", "search_depto": "SCGRAD-14"},
        {"replace_depto": "SVGRAD", "search_depto": "SCDEPGR-14"},
        {"replace_depto": "SVPOSGR", "search_depto": "SVPOSGR-14"},
        {"replace_depto": "SVPOSGR", "search_depto": "SCPOSGR-14"},
        {"replace_depto": "DVFIN", "search_depto": "ATFN"},
        {"replace_depto": "DVFIN", "search_depto": "SCTESOU-14"},
        {"replace_depto": "IAG-DIR", "search_depto": "IAG-VICE"},
        {"replace_depto": "DVADM", "search_depto": "ATAD"},
        {"replace_depto": "CENTRAL14", "search_depto": "SCMEMECAN-14"},
        {"replace_depto": "EM14", "search_depto": "MUSEUMETEL"},
        {"replace_depto": "SCAPAC", "search_depto": "SVAPAC"},
        {"replace_depto": "SCAPAC", "search_depto": "AUDIOVISUAL"},
        {"replace_depto": "SVMAD", "search_depto": "SCAPAC"},
        {"replace_depto": "EM14", "search_depto": "MUSEUMETEL"},
        {"replace_depto": "SCAPOIO", "search_depto": "SCCONRE-14"},
        {"replace_depto": "SCAPOIO", "search_depto": "SVGER-14"},
        {"replace_depto": "SCAPOIO", "search_depto": "SCVGER-14"},
        {"replace_depto": "SCAPOIO", "search_depto": "SVAPOIO"},
        {"replace_depto": "SCAPOIO", "search_depto": "SCTRANSP-14"},
        {"replace_depto": "SCAPOIO", "search_depto": "SCTRANS"},
        {"replace_depto": "SCCONT", "search_depto": "SCCONFI-14"},
        {"replace_depto": "SVAPAD", "search_depto": "SCEXP-14"},
        {"replace_depto": "SVAPAD", "search_depto": "SCPES-14"},
        {"replace_depto": "SVCOMAPIN", "search_depto": "SCAPIN"},
        {"replace_depto": "EM14", "search_depto": "MUSEUMETEL"},
        {"replace_depto": "SVCOMAT", "search_depto": "SCCOMPR-14"},
        {"replace_depto": "SVCOMAT", "search_depto": "SCPATR"},
        {"replace_depto": "SVCOMAT", "search_depto": "SCALMOX-14"},
        {"replace_depto": "SVOPROJET", "search_depto": "SCIMEX-14"},
        {"replace_depto": "SVOPROJET", "search_depto": "SCCONV-14"},
    ]
    return pd.DataFrame(similar_deptos)


def _strip_columns(dataframe: pd.DataFrame) -> pd.DataFrame:
    """
    Remove espaços em branco no início e fim das colunas de texto, mantendo
    os valores nulos (colunas que não são de texto ficam inalteradas).
    """
    df = dataframe.copy()
    for column_name in df.select_dtypes(include="object").columns:
        try:
            df[column_name] = df[column_name].str.strip()
        except AttributeError:
            pass
    return df


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def localusp_raw_data(bempatrimoniado_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        codlocusp,
        codund,
        tiplocusp,
        stiloc,
        idfblc,
        idfadr,
        idfloc,
        stacsl,
        dtacad,
        dtaultalt
        FROM LOCALUSP
        WHERE codund = 14
    """
    df = pd.read_sql(query, con=bempatrimoniado_replicado_db.get_engine())
    df = df.rename(columns={"dtaultalt": "dtaultalt_local", "dtacad": "dtacad_local"})
    return df


@dg.asset(kinds={"pandas", "mysql"})
def localusp_persisted_data(
    localusp_raw_data: pd.DataFrame, bempatrimoniado_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = bempatrimoniado_mysql_con.get_engine()
    localusp_raw_data.to_sql("localusp", con=con, if_exists="replace", index=False)
    return localusp_raw_data


@dg.asset(kinds={"python", "pandas", "sqlserver"})
def bempatrimoniado_raw_data(bempatrimoniado_replicado_db: SqlAlchemyResource) -> pd.DataFrame:
    query = """
        SELECT
        b.numpat,
        c.tipitmmat,
        b.codpestca,
        b.stabem,
        conv.nomcvn,
        conv.sglcvn,
        conv.smbmda,
        conv.vlrtotcvn,
        conv.dtaasicvn,
        conv.dtadtvcvn,
        b.modpat,
        b.epfmarpat,
        b.vlrbem,
        b.anoorc,
        b.dtacad,
        b.sglcendsp,
        b.dtaultalt,
        b.dtadocinppat,
        p.nompes,
        c.nomsgpitmmat,
        b.codlocusp
        FROM BEMPATRIMONIADO b
        LEFT JOIN PESSOA p On p.codpes = b.codpes
        LEFT JOIN BEMCONVENIO bc ON bc.numpat = b.numpat
        LEFT JOIN CONVENIO conv ON conv.codcvn = bc.codcvn
        INNER JOIN CLASSIFITEMMAT c ON c.coditmmat = b.coditmmat
    """
    df = pd.read_sql(query, con=bempatrimoniado_replicado_db.get_engine())
    df = df.rename(columns={"dtaultalt": "dtaultalt_bem", "dtacad": "dtacad_bem"})
    return df


@dg.asset(kinds={"pandas", "mysql"})
def bempatrimoniado_raw_persisted_data(
    bempatrimoniado_raw_data: pd.DataFrame, bempatrimoniado_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = bempatrimoniado_mysql_con.get_engine()
    bempatrimoniado_raw_data.to_sql("bempatrimoniado_raw", con=con, if_exists="replace", index=False)
    return bempatrimoniado_raw_data


@dg.asset(kinds={"python", "pandas"})
def bempatrimoniado_cleaned(bempatrimoniado_raw_data: pd.DataFrame) -> pd.DataFrame:
    return _strip_columns(bempatrimoniado_raw_data)


@dg.asset(kinds={"python", "pandas"})
def bempatrimoniado_unified_deptos(bempatrimoniado_cleaned: pd.DataFrame) -> pd.DataFrame:
    df = bempatrimoniado_cleaned.copy()
    for _, row in get_similar_deptos().iterrows():
        df.loc[df["sglcendsp"] == row["search_depto"], "sglcendsp"] = row["replace_depto"]
    return df


@dg.asset(kinds={"pandas", "mysql"})
def bempatrimoniado_persisted_data(
    bempatrimoniado_unified_deptos: pd.DataFrame, bempatrimoniado_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = bempatrimoniado_mysql_con.get_engine()
    bempatrimoniado_unified_deptos.to_sql("bempatrimoniado", con=con, if_exists="replace", index=False)
    return bempatrimoniado_unified_deptos


@dg.asset(kinds={"python", "pandas"})
def bempatrimoniado_with_local(
    bempatrimoniado_unified_deptos: pd.DataFrame, localusp_raw_data: pd.DataFrame
) -> pd.DataFrame:
    df = bempatrimoniado_unified_deptos.merge(localusp_raw_data, on="codlocusp", how="left")
    return df


@dg.asset(kinds={"python", "pandas"})
def computadores(bempatrimoniado_with_local: pd.DataFrame) -> pd.DataFrame:
    df = bempatrimoniado_with_local.copy()
    df = df[df["stabem"] == "Ativo"]
    df = df[df["nomsgpitmmat"].str.contains(r"^MICROCOMPUTADOR|NOTEBOOK", regex=True, na=False)]
    return df


@dg.asset(kinds={"pandas", "mysql"})
def computadores_persisted_data(
    computadores: pd.DataFrame, bempatrimoniado_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = bempatrimoniado_mysql_con.get_engine()
    computadores.to_sql("computadores", con=con, if_exists="replace", index=False)
    return computadores


@dg.asset(kinds={"python", "pandas"})
def computadores_labs(computadores: pd.DataFrame) -> pd.DataFrame:
    df = computadores.copy()
    idfblc = df["idfblc"].fillna("")
    idfloc = df["idfloc"].fillna("")
    bloco_b = idfblc.str.contains("B") & (idfloc.str.startswith("301") | idfloc.str.startswith("302"))
    bloco_f = idfblc.str.contains("F") & idfloc.str.contains(r"107|108|109", regex=True)
    principal = (idfblc == "Principal") & (idfloc.str.contains("117") | idfloc.str.contains("325"))
    principal_102 = idfblc.str.contains("Principal") & idfloc.str.contains("102")
    return df[bloco_b | bloco_f | principal | principal_102]


@dg.asset(kinds={"pandas", "mysql"})
def computadores_labs_persisted_data(
    computadores_labs: pd.DataFrame, bempatrimoniado_mysql_con: SqlAlchemyResource
) -> pd.DataFrame:
    con = bempatrimoniado_mysql_con.get_engine()
    computadores_labs.to_sql("computadores_labs", con=con, if_exists="replace", index=False)
    return computadores_labs
