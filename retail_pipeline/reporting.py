import csv
import os

from pathlib import Path
from retail_pipeline.consumer import get_database_connection

def publish_reports():

    print("Report Generation Started")

    report_directory = Path(
        os.getenv("REPORT_DIR", "/opt/airflow/reports")
    )

    report_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    reports = {

        "daily_sales": """
            SELECT *
            FROM gold.daily_sales
            ORDER BY sales_date
        """,

        "city_sales": """
            SELECT *
            FROM gold.city_sales
            ORDER BY sales_date, total_revenue DESC
        """,

        "category_sales": """
            SELECT *
            FROM gold.category_sales
            ORDER BY sales_date, total_revenue DESC
        """,

        "product_sales": """
            SELECT *
            FROM gold.product_sales
            ORDER BY sales_date, total_revenue DESC
        """,

        "data_quality": """
            SELECT
                status,
                COUNT(*) AS total_records
            FROM bronze.processing_results
            GROUP BY status
            ORDER BY status
        """
    }

    with get_database_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
            )

            for report_name, query in reports.items():

                cursor.execute(query)

                columns = [
                    column.name
                    for column in cursor.description
                ]

                file_path = (
                    report_directory / f"{report_name}.csv"
                )

                temporary_path = file_path.with_suffix(".tmp")

                with temporary_path.open(
                    "w",
                    newline="",
                    encoding="utf-8"
                ) as file:

                    writer = csv.writer(file)

                    writer.writerow(columns)

                    writer.writerows(cursor)

                temporary_path.replace(file_path)

                print(f"Report Generated: {file_path}")

    print("All Reports Generated Successfully")

if __name__ == "__main__":

    publish_reports()