import dagster as dg
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "ingressosgrad_replicado_db": SqlAlchemyResource(connection_string=dg.EnvVar("SQLSERVER_CONNECTION_STRING")),
            "ingressosgrad_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "ingressosgrad_obfuscator": ObfuscatorResource(),
        }
    )
