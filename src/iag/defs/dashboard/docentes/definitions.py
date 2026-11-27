import dagster as dg
from ...resources import SqlAlchemyResource, ObfuscatorResource


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            "docentes_mysql_con": SqlAlchemyResource(connection_string=dg.EnvVar("MARIADB_CONNECTION_STRING")),
            "docentes_obfuscator": ObfuscatorResource(),
        }
    )
