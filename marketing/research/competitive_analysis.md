# Análisis Competitivo — `wkafka` v1.5.2

| Alternativa | Propuesta de Valor | Fortalezas | Debilidades frente a `wkafka` | Diferenciador real de `wkafka` |
|---|---|---|---|---|
| `confluent-kafka-python` | Wrapper C (`librdkafka`) de alto rendimiento | Latencia C muy baja, soporte oficial Confluent | API imperativa verbosa; sin decoradores, sin serializador OpenCV/file ni Claim-Check RAM integrado | Ergonomía con decoradores `@kafka.consumer`, 5 serializadores y Claim-Check `WRedis` listo para usar |
| `kafka-python-ng` | Cliente puro Python compatible con Python 3.12+ | Sin dependencias C nativas | Bajo nivel (poll loops manuales, serialización manual de bytes, sin DLQ ni auto-escalado de particiones) | `wkafka` construye encima de `kafka-python-ng` añadiendo DLQ, `background=True`, `partition_scale=True` y Claim-Check |
| `aiokafka` | Cliente Kafka asíncrono nativo `asyncio` | Buen rendimiento en `asyncio` | No ofrece serializadores de imágenes/archivos binarios ni offloading RAM a Redis | `wkafka` soporta handlers `async def` junto a serialización multimedia y offloading Redis |
| `FastStream` | Framework moderno de mensajería para Python | Gran integración Pydantic/AsyncAPI | Enfocado a JSON/Pydantic; sin patrón Claim-Check para matrices OpenCV 1080p ni auto-escalado de particiones | Especialización en visión artificial/multimedia (`106 KB -> 166 bytes`) y workers ML largos (`background=True`) |
| `Faust` (`faust-streaming`) | Stream processing estilo Kafka Streams en Python | Windowing y tablas RocksDB | Más pesado operativamente y orientado a stream aggregations, no a transporte multimedia o tareas ML aisladas | Simplicidad sin estado de clúster RocksDB + `ThreadPoolExecutor` desacoplado |
