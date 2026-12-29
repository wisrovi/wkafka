### Tweet 1/3
Stop stuffing trace_id and tenant_id into JSON message bodies just to route Kafka events. It couples routing metadata to business schemas and breaks on binary or Pydantic payloads.

### Tweet 2/3
WKafka (v1.5.2, MIT) treats routing and diagnostics as native primitives:
- Dict-native headers={...} on producer.send (Message.headers)
- Auto DLQ headers: x-error-message, x-original-topic, x-original-offset
- partition_scale=True (KafkaAdminClient.create_partitions())

### Tweet 3/3
Requires a live Kafka/KRaft broker (enviroment/ Compose included); broker partitions cannot be shrunk once scaled. How do you route trace IDs in Kafka?

pip install wkafka
https://github.com/wisrovi/wkafka

#Python #ApacheKafka #OpenSource
