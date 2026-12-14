import argparse
import json
import os
import time

from confluent_kafka import Producer

from retail_pipeline.data_generator import generate_transaction


TOPIC_NAME = "retail.orders"


def main():

    parser = argparse.ArgumentParser(
        description="Retail Transaction Producer"
    )

    parser.add_argument("--count", type=int, default=100)

    parser.add_argument("--delay", type=float, default=0.1)

    parser.add_argument("--invalid-every", type=int, default=0)

    parser.add_argument("--duplicate-every", type=int, default=0)

    args = parser.parse_args()

    if args.count < 1 or min(
        args.delay,
        args.invalid_every,
        args.duplicate_every
    ) < 0:
        parser.error("Invalid argument values")


    kafka_config = {
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092"
        ),
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000
    }


    producer = Producer(kafka_config)

    delivered = 0

    failures = 0


    def delivery_report(error, message):

        nonlocal delivered, failures

        if error is not None:

            failures += 1

            print(f"Delivery Failed: {error}")

        else:

            delivered += 1

            print(
                f"Message Delivered | "
                f"Topic: {message.topic()} | "
                f"Partition: {message.partition()} | "
                f"Offset: {message.offset()}"
            )


    def send_transaction(transaction):

        producer.produce(
            topic=TOPIC_NAME,
            key=transaction["event_id"],
            value=json.dumps(transaction),
            callback=delivery_report
        )

        producer.poll(0)


    print("Retail Kafka Producer Started")
    print("-" * 60)


    for i in range(1, args.count + 1):

        invalid = (
            args.invalid_every > 0
            and i % args.invalid_every == 0
        )

        transaction = generate_transaction(invalid=invalid)

        send_transaction(transaction)

        if (
            args.duplicate_every > 0
            and i % args.duplicate_every == 0
        ):

            send_transaction(transaction)

        time.sleep(args.delay)


    pending = producer.flush(35)


    print("-" * 60)

    print("Producer Execution Completed")

    print(f"Delivered Messages: {delivered}")

    print(f"Failed Messages: {failures}")

    print(f"Pending Messages: {pending}")

    if failures or pending:
        raise RuntimeError("Some Kafka messages were not delivered")


if __name__ == "__main__":

    main()