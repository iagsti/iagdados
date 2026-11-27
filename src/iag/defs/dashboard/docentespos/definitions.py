import dagster as dg
from ...pessoasinfo.resources import LocalsApiResource, PessoasResource
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.definitions import LOCALS_API_URL


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "docentespos_replicado_db": SqlAlchemyResource(connection_string=dg.EnvVar("SQLSERVER_CONNECTION_STRING")),
            "docentespos_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "docentespos_obfuscator": ObfuscatorResource(),
            "docentespos_locals_api": LocalsApiResource(api_url=LOCALS_API_URL),
            "docentespos_resources": PessoasResource(),
        }
    )
