**Versión en español (primer comentario del autor):**

Hola comunidad. Dejo también el resumen en español por si a alguien del equipo le resulta útil.

Incrustar `trace_id` y `tenant_id` dentro del cuerpo JSON de cada mensaje acopla metadatos de enrutamiento con el esquema de negocio—y se rompe en cuanto un consumidor procesa binarios, imágenes o modelos Pydantic.

Construí `WKafka` (`v1.5.2`, licencia MIT, sobre `kafka-python-ng ^2.2.2`) para que los headers, claves de partición, diagnósticos de DLQ y el escalado de particiones trabajen como primitivas nativas:

1. **Headers nativos con diccionarios (`wkafka/controller/wkafka.py` y `wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` acepta dicts de Python, y `@kafka.consumer` recibe un objeto `Message` con `msg.topic`, `msg.offset`, `msg.key`, `msg.headers` y `msg.value`.
2. **Headers automáticos de diagnóstico en DLQ (`wkafka/core/manager.py#L422-L431`):** Los mensajes fallidos enviados a la Dead Letter Queue incluyen automáticamente `x-error-message`, `x-original-topic` y `x-original-offset`.
3. **Escalado de particiones (`wkafka/core/manager.py#L578-L625`):** Con `partition_scale=True`, invoca `KafkaAdminClient.create_partitions()` para alinear las particiones del topic con los handlers registrados.

Instalación: `pip install wkafka`

Límites honestos: requiere un broker Kafka o KRaft activo (`enviroment/`), las particiones creadas con `create_partitions()` no se pueden reducir después, y los tests locales requieren `kafka-python-ng` y `poetry`.

¿Enrutáis los `trace_id` en headers de Kafka o dentro del payload JSON?

Repo (MIT, 17 suites de ejemplo): https://github.com/wisrovi/wkafka
