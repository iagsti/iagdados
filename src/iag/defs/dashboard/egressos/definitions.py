import dagster as dg
from ...pessoasinfo.resources import PessoasResource
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "egressos_replicado_db": SqlAlchemyResource(connection_string=dg.EnvVar("SQLSERVER_CONNECTION_STRING")),
            "egressos_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "egressos_obfuscator": ObfuscatorResource(),
            "egressos_resources": PessoasResource(),
        }
    )
