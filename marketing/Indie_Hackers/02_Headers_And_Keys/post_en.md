# Why we stopped stuffing trace_id and tenant_id into Kafka JSON bodies

When shipping a Python service on Apache Kafka, embedding routing metadata like `trace_id` or `tenant_id` inside the JSON message body feels quick—until a consumer starts receiving binary frames, images, or strict Pydantic models.

Suddenly your routing layer is coupled to every payload schema, and Dead Letter Queue debugging turns into manual payload guesswork.

In **WKafka** (`v1.5.2`, MIT, built on `kafka-python-ng ^2.2.2`), we made headers, DLQ diagnostics, and partition scaling native primitives:

```bash
pip install wkafka
```

```python
from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", partition_scale=True)

@kafka.consumer(topic="orders", format="json")
def on_order(msg):
    print(msg.topic, msg.offset, msg.key, msg.headers, msg.value)

with kafka.producer() as p:
    p.send(topic="orders", key="tenant-42", value={"total": 99.5}, headers={"trace_id": "abc-123"}, format="json")
```

**What worked in practice:**
- **Dict-native headers (`wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` accepts Python dicts and exposes `msg.headers` alongside `msg.topic`, `msg.offset`, `msg.key`, and `msg.value`.
- **Automatic DLQ diagnostic headers (`wkafka/core/manager.py#L422-L431`):** Failed messages routed to a Dead Letter Queue automatically carry `x-error-message`, `x-original-topic`, and `x-original-offset`.
- **Topic partition scaling (`wkafka/core/manager.py#L578-L625`):** `partition_scale=True` calls `KafkaAdminClient.create_partitions()` to align topic partitions with registered handlers.

**The honest trade-off:** Requires a live Kafka or KRaft broker (Docker Compose included in `enviroment/`), `create_partitions()` cannot shrink broker partitions once increased, and running local unit tests requires `kafka-python-ng` and `poetry`.

How do you keep Kafka routing metadata decoupled from payload schemas?

https://github.com/wisrovi/wkafka
