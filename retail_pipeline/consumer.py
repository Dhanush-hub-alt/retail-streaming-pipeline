import os

import psycopg

from confluent_kafka import (
    Consumer,
    KafkaException,
    TopicPartition
)


TOPIC_NAME = "retail.orders"


def get_database_connection():

    return psycopg.connect(
        host=os.environ["WAREHOUSE_HOST"],
        port=os.environ["WAREHOUSE_PORT"],
        dbname=os.environ["WAREHOUSE_DB"],
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"],
        connect_timeout=10
    )


def ingest_kafka(max_messages=1000):

    kafka_config = {

        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092"
        ),

        "group.id": os.getenv(
            "KAFKA_GROUP_ID",
            "retail-warehouse-consumer"
        ),

        "auto.offset.reset": "earliest",

        "enable.auto.commit": False,

        "enable.auto.offset.store": False
    }

    consumer = Consumer(kafka_config)

    consumer.subscribe([TOPIC_NAME])

    records = []

    offsets = {}

    print("Retail Kafka Consumer Started")
    print("-" * 60)

    try:

        messages = consumer.consume(
            num_messages=max_messages,
            timeout=20
        )

        for message in messages:

            if message.error():
                raise KafkaException(message.error())

            topic = message.topic()

            partition = message.partition()

            offset = message.offset()

            records.append((
                topic,
                partition,
                offset,
                message.key(),
                message.value()
            ))

            partition_key = (topic, partition)

            offsets[partition_key] = max(
                offsets.get(partition_key, 0),
                offset + 1
            )

            print(
                f"Message Received | "
                f"Partition: {partition} | "
                f"Offset: {offset}"
            )

        if not records:

            if not consumer.assignment():
                raise RuntimeError(
                    "Kafka partition assignment not received"
                )

            print("No new messages found")

            return 0

        insert_query = """
            INSERT INTO bronze.orders (
                topic,
                partition_id,
                kafka_offset,
                message_key,
                raw_payload
            )
            VALUES (%s, %s, %s, %s, %s)

            ON CONFLICT (
                topic,
                partition_id,
                kafka_offset
            )
            DO NOTHING
        """

        # Save records and commit PostgreSQL transaction

        with get_database_connection() as connection:

            with connection.cursor() as cursor:

                cursor.executemany(
                    insert_query,
                    records
                )

        print("PostgreSQL transaction committed")

        # Commit Kafka offsets only after database success

        commit_offsets = [

            TopicPartition(
                topic,
                partition,
                next_offset
            )

            for (topic, partition), next_offset
            in offsets.items()
        ]

        committed = consumer.commit(
            offsets=commit_offsets,
            asynchronous=False
        )

        for partition in committed:

            if partition.error is not None:
                raise KafkaException(partition.error)

        print("Kafka offsets committed")

        print("-" * 60)

        print("Consumer Execution Completed")

        print(f"Messages Processed: {len(records)}")

        return len(records)

    finally:

        consumer.close()

        print("Kafka Consumer Closed")


if __name__ == "__main__":

    ingest_kafka()