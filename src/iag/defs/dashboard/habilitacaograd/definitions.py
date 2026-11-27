import dagster as dg
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "habilitacaograd_replicado_db": SqlAlchemyResource(connection_string=dg.EnvVar("SQLSERVER_CONNECTION_STRING")),
            "habilitacaograd_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "habilitacaograd_obfuscator": ObfuscatorResource(),
        }
    )
