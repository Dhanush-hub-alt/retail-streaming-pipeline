from pathlib import Path
from retail_pipeline.consumer import get_database_connection

def initialize_database():

    print("Database Initialization Started")

    schema_path = (
        Path(__file__).resolve().parent.parent
        / "sql"
        / "schema.sql"
    )

    sql_script = schema_path.read_text(
        encoding="utf-8-sig"
    )

    with get_database_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute(sql_script)

    print("Database Initialized Successfully")

if __name__ == "__main__":

    initialize_database()