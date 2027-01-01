"""Send events to Kafka at a steady rate: python -m benchmarks.producer TOPIC RATE SECONDS"""

import json
import sys
import time

from confluent_kafka import Producer

from connectors.connections import KafkaConnection

TICK = 0.01


def main(topic: str, rate: int, seconds: int) -> None:
    config = KafkaConnection.from_env().client_config()
    producer = Producer(config | {"linger.ms": 5, "queue.buffering.max.messages": 1_000_000})
    failed = 0

    def delivered(error: object, _message: object) -> None:
        nonlocal failed
        failed += error is not None

    note = "x" * 140
    sent, start = 0, time.time()
    while (now := time.time() - start) < seconds:
        while sent < now * rate:
            value = f'{{"id":{sent},"customer":{sent % 100_000},"amount":12.5,"note":"{note}"}}'
            try:
                producer.produce(topic, value, key=str(sent % 100_000), on_delivery=delivered)
            except BufferError:
                producer.poll(0.1)
                continue
            sent += 1
            if sent % 1000 == 0:
                producer.poll(0)
                if time.time() - start >= seconds:
                    break
        producer.poll(0)
        time.sleep(TICK)
    elapsed = time.time() - start
    producer.flush(60)
    print(json.dumps({"sent": sent, "failed": failed, "seconds": elapsed, "start": start}))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]))
