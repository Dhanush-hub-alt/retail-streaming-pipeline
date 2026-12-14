from retail_pipeline.consumer import get_database_connection

from retail_pipeline.validation import validate_transaction


def transform_data(batch_size=1000):

    accepted = 0
    rejected = 0
    duplicates = 0

    print("Retail Data Transformation Started")
    print("-" * 60)

    with get_database_connection() as connection:

        with connection.cursor() as cursor:

            # Retrieve unprocessed Bronze records

            cursor.execute("""
                SELECT
                    b.raw_id,
                    b.raw_payload
                FROM bronze.orders b

                WHERE NOT EXISTS (
                    SELECT 1
                    FROM bronze.processing_results p
                    WHERE p.raw_id = b.raw_id
                )

                ORDER BY b.raw_id

                LIMIT %s

                FOR UPDATE OF b SKIP LOCKED
            """, (batch_size,))

            records = cursor.fetchall()

            print(f"Records Found: {len(records)}")


            for raw_id, raw_payload in records:

                transaction, error = validate_transaction(
                    raw_payload
                )


                # Case 1: Invalid transaction

                if error:

                    rejected += 1

                    status = "REJECTED"

                    reason = error

                    print(
                        f"Raw ID: {raw_id} | "
                        f"Rejected | {reason}"
                    )


                else:

                    # Insert validated transaction

                    cursor.execute("""
                        INSERT INTO silver.orders (

                            event_id,
                            raw_id,
                            customer_id,
                            product_id,
                            category,
                            city,
                            quantity,
                            unit_price,
                            event_time

                        )

                        VALUES (
                            %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s
                        )

                        ON CONFLICT (event_id)
                        DO NOTHING

                        RETURNING event_id

                    """, (

                        transaction["event_id"],
                        raw_id,
                        transaction["customer_id"],
                        transaction["product_id"],
                        transaction["category"],
                        transaction["city"],
                        transaction["quantity"],
                        transaction["unit_price"],
                        transaction["event_time"]

                    ))


                    inserted = cursor.fetchone()


                    # Case 2: Duplicate transaction

                    if inserted is None:

                        duplicates += 1

                        status = "DUPLICATE"

                        reason = "Event ID already exists"

                        print(
                            f"Raw ID: {raw_id} | Duplicate"
                        )


                    # Case 3: Valid transaction

                    else:

                        accepted += 1

                        status = "ACCEPTED"

                        reason = None

                        print(
                            f"Raw ID: {raw_id} | Accepted"
                        )


                # Record processing status

                cursor.execute("""
                    INSERT INTO bronze.processing_results (
                        raw_id,
                        status,
                        reason
                    )

                    VALUES (%s, %s, %s)

                """, (
                    raw_id,
                    status,
                    reason
                ))


    # Database transaction committed successfully

    print("-" * 60)
    print("Transformation Completed Successfully")

    print(f"Total Processed: {len(records)}")
    print(f"Accepted Records: {accepted}")
    print(f"Rejected Records: {rejected}")
    print(f"Duplicate Records: {duplicates}")

    return {
        "processed": len(records),
        "accepted": accepted,
        "rejected": rejected,
        "duplicates": duplicates
    }


if __name__ == "__main__":

    transform_data()