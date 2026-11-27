import dagster as dg
from ...pessoasinfo.resources import LocalsApiResource, PessoasResource
from ...resources import SqlAlchemyResource, ObfuscatorResource
from ...pessoasinfo.definitions import LOCALS_API_URL


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "orientandospos_replicado_db": SqlAlchemyResource(connection_string=dg.EnvVar("SQLSERVER_CONNECTION_STRING")),
            "orientandospos_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "orientandospos_obfuscator": ObfuscatorResource(),
            "orientandospos_locals_api": LocalsApiResource(api_url=LOCALS_API_URL),
            "orientandospos_resources": PessoasResource(),
        }
    )
