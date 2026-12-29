---
title: "Deja de acoplar trace IDs al JSON de Kafka: headers nativos y escalado de particiones con WKafka"
published: false
tags:
  - python
  - kafka
  - spanish
  - opensource
---

Incrustar `trace_id` y `tenant_id` dentro del cuerpo JSON acopla los metadatos de enrutamiento al esquema de negocio—y se rompe en cuanto un consumidor cambia a payloads binarios, imágenes o modelos Pydantic.

## La solución (`WKafka` v1.5.2, MIT)

Construido sobre `kafka-python-ng ^2.2.2`, `WKafka` trata los headers de mensaje, las claves de partición, el diagnóstico DLQ y el escalado de particiones en el broker como primitivas nativas:

1. **Headers con diccionarios (`wkafka/controller/wkafka.py` y `wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` acepta diccionarios Python, y los handlers `@kafka.consumer` reciben `msg.topic`, `msg.offset`, `msg.key`, `msg.headers` y `msg.value`.
2. **Headers automáticos en DLQ (`wkafka/core/manager.py#L422-L431`):** Los mensajes fallidos enviados a una Dead Letter Queue añaden automáticamente `x-error-message`, `x-original-topic` y `x-original-offset`.
3. **Escalado de particiones del topic (`wkafka/core/manager.py#L578-L625`):** Activar `partition_scale=True` invoca `KafkaAdminClient.create_partitions()` para igualar las particiones del topic con los handlers registrados.

### Instalación

```bash
pip install wkafka
```

### Ejemplo ejecutable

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

### Límites honestos

- Requiere un broker Apache Kafka o KRaft activo (se incluye Docker Compose en `enviroment/`).
- `partition_scale=True` aumenta las particiones del topic vía `KafkaAdminClient.create_partitions()`, y en Kafka las particiones no pueden reducirse una vez ampliadas.
- Ejecutar la suite local de tests unitarios requiere `kafka-python-ng` y `poetry`.

¿Enrutas tus trace IDs en headers de Kafka o dentro del payload JSON?

**Repositorio (MIT, 17 suites de ejemplos):** https://github.com/wisrovi/wkafka
