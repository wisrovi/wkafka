**Title:** [P] Dict-native Kafka headers, automatic DLQ diagnostics, and partition scaling in Python (WKafka v1.5.2, MIT)

Embedding `trace_id` and `tenant_id` inside JSON message bodies couples routing metadata to business schemas—and breaks as soon as a consumer handles binary, image, or Pydantic payloads.

I built `WKafka` (`v1.5.2`, MIT, on top of `kafka-python-ng ^2.2.2`) so message headers, partition keys, DLQ diagnostics, and broker topic partition scaling work as native primitives.

**Three architectural details:**
1. **Dict-native headers (`wkafka/controller/wkafka.py` & `wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` accepts Python dicts, and `@kafka.consumer` receives a `Message` object exposing `msg.topic`, `msg.offset`, `msg.key`, `msg.headers`, and `msg.value`.
2. **Automatic DLQ diagnostic headers (`wkafka/core/manager.py#L422-L431`):** Failed messages routed to a Dead Letter Queue automatically include `x-error-message`, `x-original-topic`, and `x-original-offset`.
3. **Topic partition scaling (`wkafka/core/manager.py#L578-L625`):** Setting `partition_scale=True` invokes `KafkaAdminClient.create_partitions()` to align broker topic partitions with registered consumer handlers.

```python
from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", partition_scale=True)

@kafka.consumer(topic="orders", format="json")
def on_order(msg):
    print(msg.topic, msg.offset, msg.key, msg.headers, msg.value)

with kafka.producer() as p:
    p.send(topic="orders", key="tenant-42", value={"total": 99.5}, headers={"trace_id": "abc-123"}, format="json")

kafka.run_consumers()
```

Install with `pip install wkafka`.

**Honest limitations:**
- Requires a running Apache Kafka or KRaft broker (Docker Compose included in `enviroment/`).
- `partition_scale=True` increases broker topic partitions via `KafkaAdminClient.create_partitions()`, and Kafka partitions cannot be shrunk once increased.
- Running the local unit tests requires `kafka-python-ng` and `poetry`.

Do you route trace IDs in Kafka headers or inside your JSON payloads?

Repo (MIT, 17 example suites): https://github.com/wisrovi/wkafka
