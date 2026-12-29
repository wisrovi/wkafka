# Pilares Editoriales — `wkafka` v1.5.2

1. **Ergonomía Declarativa con Decoradores (`@kafka.consumer`)**: Eliminación de boilerplate de `poll()` y context managers seguros.
2. **Serialización Multimodal Nativa**: JSON, YAML, OpenCV/Pillow (`format="image"`), binarios (`format="file"`) y Pydantic v1/v2.
3. **Claim-Check RAM Offloading (`WRedis`)**: Streaming 1080p a 30 FPS reduciendo `106.0 KB -> 166 bytes` (`654×`) y `-34%` de latencia E2E.
4. **Resiliencia & Entrega At-Least-Once**: `auto_commit=False`, `msg.commit()`, reintentos exponenciales y Dead Letter Queue (DLQ).
5. **Concurrencia ML & Auto-Escalado**: `background=True` (`ThreadPoolExecutor`) y `partition_scale=True` vía `KafkaAdminClient`.
6. **Seguridad & Producción Enterprise**: SASL (`PLAIN`, `SCRAM-256`, `SCRAM-512`), SSL/TLS, SOCKS5 y compresión Snappy/Gzip.
