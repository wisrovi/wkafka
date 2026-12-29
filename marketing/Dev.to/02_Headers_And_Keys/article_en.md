---
title: "Stop coupling trace IDs to Kafka JSON payloads: dict-native headers & partition scaling with WKafka"
published: false
tags:
  - python
  - kafka
  - dataengineering
  - opensource
---

Embedding `trace_id` and `tenant_id` inside JSON message bodies couples routing metadata to business schemas—and breaks as soon as a consumer switches to binary, image, or Pydantic payloads.

## The Solution (`WKafka` v1.5.2, MIT)

Built on `kafka-python-ng ^2.2.2`, `WKafka` treats message headers, partition keys, DLQ diagnostics, and broker topic partition scaling as first-class primitives:

1. **Dict-native headers (`wkafka/controller/wkafka.py` & `wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` accepts Python dicts, and `@kafka.consumer` handlers receive `msg.topic`, `msg.offset`, `msg.key`, `msg.headers`, and `msg.value`.
2. **Automatic DLQ headers (`wkafka/core/manager.py#L422-L431`):** Failed messages routed to a Dead Letter Queue automatically carry `x-error-message`, `x-original-topic`, and `x-original-offset`.
3. **Topic partition scaling (`wkafka/core/manager.py#L578-L625`):** Setting `partition_scale=True` invokes `KafkaAdminClient.create_partitions()` to align broker topic partitions with registered handlers.

### Install

```bash
pip install wkafka
```

### Runnable Example

```python
from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", partition_scale=True)

@kafka.consumer(topic="orders", format="json")
def on_order(msg):
    print(msg.topic, msg.offset, msg.key, msg.headers, msg.value)

with kafka.producer() as p:
    p.send(
        topic="orders",
        key="tenant-42",
        value={"total": 99.5},
        headers={"trace_id": "abc-123"},
        format="json",
    )

kafka.run_consumers()
```

### Honest Boundaries

- Requires a running Apache Kafka or KRaft broker (Docker Compose included in `enviroment/`).
- `partition_scale=True` increases broker topic partitions via `KafkaAdminClient.create_partitions()`, and Kafka partitions cannot be shrunk once increased.
- Running the local unit tests requires `kafka-python-ng` and `poetry`.

Do you route trace IDs in Kafka headers or inside the JSON payload?

**Repository (MIT, 17 example suites):** https://github.com/wisrovi/wkafka
