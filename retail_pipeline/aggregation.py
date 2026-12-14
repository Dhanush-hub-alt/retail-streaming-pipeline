from retail_pipeline.consumer import get_database_connection


def aggregate_sales():

    print("Retail Sales Aggregation Started")
    print("-" * 60)

    with get_database_connection() as connection:

        with connection.cursor() as cursor:

            # Ensure all aggregations use the same data snapshot

            cursor.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
            )

            # Clear previously generated Gold records

            cursor.execute("""
                TRUNCATE TABLE
                    gold.daily_sales,
                    gold.city_sales,
                    gold.category_sales,
                    gold.product_sales
            """)

            print("Previous Gold Data Cleared")


            # =====================================
            # 1. DAILY SALES AGGREGATION
            # =====================================

            cursor.execute("""
                INSERT INTO gold.daily_sales (

                    sales_date,
                    total_orders,
                    total_units_sold,
                    total_revenue,
                    average_order_value

                )

                SELECT

                    (event_time AT TIME ZONE 'UTC')::DATE,

                    COUNT(*),

                    SUM(quantity),

                    SUM(revenue),

                    ROUND(AVG(revenue), 2)

                FROM silver.orders

                GROUP BY 1
            """)

            print(
                f"Daily Sales Records: {cursor.rowcount}"
            )


            # =====================================
            # 2. CITY-WISE SALES AGGREGATION
            # =====================================

            cursor.execute("""
                INSERT INTO gold.city_sales (

                    sales_date,
                    city,
                    total_orders,
                    total_units_sold,
                    total_revenue

                )

                SELECT

                    (event_time AT TIME ZONE 'UTC')::DATE,

                    city,

                    COUNT(*),

                    SUM(quantity),

                    SUM(revenue)

                FROM silver.orders

                GROUP BY 1, 2
            """)

            print(
                f"City Sales Records: {cursor.rowcount}"
            )


            # =====================================
            # 3. CATEGORY-WISE SALES AGGREGATION
            # =====================================

            cursor.execute("""
                INSERT INTO gold.category_sales (

                    sales_date,
                    category,
                    total_orders,
                    total_units_sold,
                    total_revenue

                )

                SELECT

                    (event_time AT TIME ZONE 'UTC')::DATE,

                    category,

                    COUNT(*),

                    SUM(quantity),

                    SUM(revenue)

                FROM silver.orders

                GROUP BY 1, 2
            """)

            print(
                f"Category Sales Records: {cursor.rowcount}"
            )


            # =====================================
            # 4. PRODUCT-WISE SALES AGGREGATION
            # =====================================

            cursor.execute("""
                INSERT INTO gold.product_sales (

                    sales_date,
                    product_id,
                    total_orders,
                    total_units_sold,
                    total_revenue

                )

                SELECT

                    (event_time AT TIME ZONE 'UTC')::DATE,

                    product_id,

                    COUNT(*),

                    SUM(quantity),

                    SUM(revenue)

                FROM silver.orders

                GROUP BY 1, 2
            """)

            print(
                f"Product Sales Records: {cursor.rowcount}"
            )


    print("-" * 60)

    print("Gold Layer Aggregation Completed Successfully")


if __name__ == "__main__":

    aggregate_sales()