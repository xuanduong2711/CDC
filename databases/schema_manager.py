# dùng python tạo database-schema với MySQL, MongoDB
from mysql.connector import Error
from pathlib import Path
import traceback


def create_mysql_schema(connection, cursor, database: str = "CDC_SQL"):
    """Create a MySQL database and execute statements from src/sql/schema.sql.

    This function will drop the database if it exists, create it, and run
    the SQL commands found in the schema file. Errors are handled and
    logged; function returns early on failure.
    """
    try:
        cursor.execute(f"DROP DATABASE IF EXISTS `{database}`")
        print(f"---------DROP database : {database} in MySQL---------")
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{database}`")
        print(f"---------CREATE database : {database} in MySQL---------")

        connection.database = database
        connection.commit()
    except Error as e:
        print(f"Error creating/dropping database {database}: {e}")
        return

    # locate schema file relative to project root
    sql_file_path = Path(__file__).resolve().parent.parent / 'src' / 'sql' / 'schema.sql'
    if not sql_file_path.exists():
        print(f"Schema file not found: {sql_file_path}")
        return

    try:
        with open(sql_file_path, 'r', encoding='utf-8') as f:
            sql_script = f.read()
    except Exception as e:
        print(f"Error reading schema file: {e}")
        traceback.print_exc()
        return

    # Naive split on ';' — suitable for simple schema files without
    # DELIMITER/procedure blocks. Adjust if schema includes stored procs.
    sql_commands = [cmd.strip() for cmd in sql_script.split(";") if cmd.strip()]
    for cmd in sql_commands:
        try:
            cursor.execute(cmd)
            print(f'--------------Executed MySQL Command: {cmd}-----------')
        except Error as e:
            print(f"Failed executing command: {e}\nCommand: {cmd}")
            try:
                connection.rollback()
            except Exception:
                pass
            return

    try:
        connection.commit()
    except Exception as e:
        print(f"Failed to commit changes: {e}")
        traceback.print_exc()
        return

    print("----------CREATED MySQL SCHEMA-------------")


