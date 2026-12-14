from retail_pipeline.consumer import get_database_connection

def check_data_quality():

    print("Data Quality Checks Started")
    print("-" * 60)

    with get_database_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
            )

            # Bronze record count

            cursor.execute("""
                SELECT COUNT(*)
                FROM bronze.orders
            """)

            bronze_count = cursor.fetchone()[0]

            # Processing status counts

            cursor.execute("""
                SELECT
                    COUNT(*) FILTER (
                        WHERE status = 'ACCEPTED'
                    ),
                    COUNT(*) FILTER (
                        WHERE status = 'REJECTED'
                    ),
                    COUNT(*) FILTER (
                        WHERE status = 'DUPLICATE'
                    )
                FROM bronze.processing_results
            """)

            accepted, rejected, duplicates = cursor.fetchone()

            # Silver metrics

            cursor.execute("""
                SELECT
                    COUNT(*),
                    COALESCE(SUM(quantity), 0),
                    COALESCE(SUM(revenue), 0)
                FROM silver.orders
            """)

            silver_metrics = cursor.fetchone()

            silver_count = silver_metrics[0]

            processed_count = accepted + rejected + duplicates

            pending_count = bronze_count - processed_count

            print(f"Bronze Records: {bronze_count}")
            print(f"Silver Records: {silver_count}")
            print(f"Accepted Records: {accepted}")
            print(f"Rejected Records: {rejected}")
            print(f"Duplicate Records: {duplicates}")
            print(f"Pending Records: {pending_count}")

            # Check Bronze reconciliation

            if pending_count < 0:

                raise ValueError(
                    "Bronze record count mismatch"
                )

            print("Bronze Reconciliation: PASSED")

            # Check Silver reconciliation

            if accepted != silver_count:

                raise ValueError(
                    "Silver record count mismatch"
                )

            print("Silver Reconciliation: PASSED")

            # Check invalid Silver records

            cursor.execute("""
                SELECT COUNT(*)
                FROM silver.orders
                WHERE quantity <= 0
                   OR unit_price <= 0
                   OR revenue <= 0
            """)

            invalid_count = cursor.fetchone()[0]

            if invalid_count > 0:

                raise ValueError(
                    "Invalid records found in Silver Layer"
                )

            print("Silver Data Validation: PASSED")

            # Check all Gold tables

            gold_tables = [
                "daily_sales",
                "city_sales",
                "category_sales",
                "product_sales"
            ]

            for table in gold_tables:

                cursor.execute(f"""
                    SELECT
                        COALESCE(SUM(total_orders), 0),
                        COALESCE(SUM(total_units_sold), 0),
                        COALESCE(SUM(total_revenue), 0)
                    FROM gold.{table}
                """)

                gold_metrics = cursor.fetchone()

                if gold_metrics != silver_metrics:

                    raise ValueError(
                        f"Gold metrics mismatch: {table}"
                    )

                print(f"Gold {table}: PASSED")

    print("-" * 60)
    print("All Data Quality Checks Passed")

    return {
        "bronze_records": bronze_count,
        "silver_records": silver_count,
        "accepted": accepted,
        "rejected": rejected,
        "duplicates": duplicates,
        "pending": pending_count
    }

if __name__ == "__main__":

    check_data_quality()