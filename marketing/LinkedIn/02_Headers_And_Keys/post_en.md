Structured Kafka Headers & Partition Scaling in Python with WKafka

Passing trace IDs inside JSON message bodies couples routing metadata to business payloads—and manual partition provisioning slows down multi-worker deployments.

In WKafka (v1.5.2, MIT, built on kafka-python-ng ^2.2.2), message headers, partition keys, and automatic topic partition scaling are first-class primitives across producers, consumers, and Dead Letter Queues.

Key verified capabilities:
- Dict-native headers on send and consume: Producer send(..., headers={...}) and Consumer msg.headers decode metadata cleanly alongside msg.topic, msg.offset, and msg.key without mutating your payload schema.
- Automatic DLQ diagnostic headers: Failed messages automatically carry x-error-message, x-original-topic, and x-original-offset in Dead Letter Queue headers.
- Automatic topic partition scaling: Setting partition_scale=True scales broker topic partitions via KafkaAdminClient.create_partitions() to match your registered consumer handlers alongside background=True ML execution.

Install & run:
pip install wkafka

from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", partition_scale=True)

@kafka.consumer(topic="orders", format="json")
def on_order(msg):
    print(msg.topic, msg.offset, msg.key, msg.headers, msg.value)

with kafka.producer() as p:
    p.send(topic="orders", key="tenant-42", value={"total": 99.5}, headers={"trace_id": "abc-123"}, format="json")

kafka.run_consumers()

Honest boundaries: Requires a running Apache Kafka or KRaft broker (Docker Compose included in enviroment/), partition_scale=True alters topic partition counts on the broker via KafkaAdminClient (note that Kafka partitions cannot be shrunk once increased), and local unit tests require kafka-python-ng and poetry.

Do you route trace IDs and tenant metadata in Kafka headers or inside the JSON payload?

https://github.com/wisrovi/wkafka

#Python #ApacheKafka #DataEngineering #OpenSource #WisroviSuite
