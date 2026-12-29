# Headers Estructurados, Diagnóstico en DLQ y Escalado de Particiones en Kafka con Python

## Cómo mantener los metadatos de enrutamiento en headers de Kafka y automatizar el escalado de particiones elimina el acoplamiento de esquemas y scripts manuales

En muchos pipelines de Kafka en Python, los equipos empiezan incrustando `trace_id`, `tenant_id` y contadores de reintentos directamente dentro del cuerpo JSON del mensaje. Ese atajo acopla los metadatos de enrutamiento al esquema de negocio—y se rompe en cuanto un consumidor cambia a payloads binarios, imágenes o modelos Pydantic.

Al mismo tiempo, escalar un servicio entre varios handlers suele frenarse por el aprovisionamiento manual de particiones, mientras los mensajes en Dead Letter Queue (DLQ) llegan sin contexto claro del fallo.

Este artículo explica cómo **WKafka** (`v1.5.2`, licencia MIT, construido sobre `kafka-python-ng ^2.2.2`) gestiona headers de mensaje, metadatos diagnósticos en DLQ y escalado de particiones en el broker.

---

## 1. El problema técnico: acoplamiento de payload y DLQs ciegas

1. **Metadatos dentro del payload:** Meter `trace_id` en el JSON obliga a cada productor y validador a transportar campos de infraestructura ajenos al dominio.
2. **Alineación manual de particiones:** Registrar más handlers consumidores no incrementa automáticamente las particiones del topic en el broker.
3. **Fallos opacos:** Enviar registros fallidos a una DLQ sin `x-error-message`, `x-original-topic` y `x-original-offset` convierte el diagnóstico en adivinanza.

---

## 2. Decisiones arquitectónicas en WKafka

1. **Headers nativos con diccionarios (`wkafka/controller/wkafka.py` y `wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` acepta diccionarios Python estándar, y los handlers `@kafka.consumer` reciben un objeto `Message` que expone `msg.topic`, `msg.offset`, `msg.key`, `msg.headers` y `msg.value`.
2. **Headers diagnósticos automáticos en DLQ (`wkafka/core/manager.py#L422-L431`):** Cuando se agotan los reintentos y un mensaje pasa a la DLQ, `WKafka` conserva los headers originales e inyecta `x-error-message`, `x-original-topic` y `x-original-offset`.
3. **Escalado de particiones del topic en el broker (`wkafka/core/manager.py#L578-L625`):** Activar `partition_scale=True` utiliza `KafkaAdminClient.create_partitions()` para escalar las particiones del topic e igualar los handlers consumidores registrados.

---

## 3. Implementación y ejemplo ejecutable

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
    p.send(
        topic="orders",
        key="tenant-42",
        value={"total": 99.5},
        headers={"trace_id": "abc-123"},
        format="json",
    )

kafka.run_consumers()
```

---

## 4. Trade-offs y límites operativos honestos

- **Dependencia de broker:** `WKafka` requiere un broker Apache Kafka o KRaft activo (se incluye Docker Compose en `enviroment/`).
- **El escalado de particiones es irreversible:** `partition_scale=True` aumenta las particiones del topic en el broker mediante `KafkaAdminClient.create_partitions()`. En Apache Kafka las particiones no pueden reducirse una vez ampliadas, así que úsalo de forma deliberada.
- **Entorno de pruebas:** Ejecutar la suite local de tests unitarios requiere tener instalados `kafka-python-ng` y `poetry`.

---

## 5. Conclusiones

Tratar los headers de Kafka como diccionarios Python de primera clase, enriquecer automáticamente los registros DLQ con metadatos de origen y alinear particiones declarativamente mantiene limpios los payloads y trazables los fallos.

¿Guardas tus trace IDs y metadatos de tenant en headers de Kafka o dentro del payload JSON?

**Recursos:**
- Código fuente y 17 suites de ejemplos ejecutables (MIT): https://github.com/wisrovi/wkafka
