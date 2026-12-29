# Por qué dejamos de meter trace_id y tenant_id dentro del JSON en Kafka

Cuando lanzas un servicio Python con Apache Kafka, incrustar metadatos de enrutamiento como `trace_id` o `tenant_id` dentro del cuerpo JSON parece rápido—hasta que un consumidor empieza a recibir binarios, imágenes o modelos Pydantic estrictos.

De repente tu capa de enrutamiento queda acoplada al esquema de negocio, y depurar la Dead Letter Queue se vuelve adivinar payloads manualmente.

En **WKafka** (`v1.5.2`, MIT, sobre `kafka-python-ng ^2.2.2`), convertimos los headers, diagnósticos DLQ y escalado de particiones en primitivas nativas:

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

**Lo que funcionó en producción:**
- **Headers nativos con dicts (`wkafka/core/models.py#L19-L26`):** `producer.send(..., headers={...})` acepta diccionarios Python y expone `msg.headers` junto a `msg.topic`, `msg.offset`, `msg.key` y `msg.value`.
- **Headers automáticos en DLQ (`wkafka/core/manager.py#L422-L431`):** Los mensajes fallidos enviados a la Dead Letter Queue incluyen automáticamente `x-error-message`, `x-original-topic` y `x-original-offset`.
- **Escalado de particiones (`wkafka/core/manager.py#L578-L625`):** `partition_scale=True` invoca `KafkaAdminClient.create_partitions()` para alinear las particiones del topic con los handlers registrados.

**El trade-off honesto:** Requiere un broker Kafka o KRaft activo (Docker Compose incluido en `enviroment/`), `create_partitions()` no puede reducir particiones tras crearlas, y ejecutar los tests unitarios locales requiere `kafka-python-ng` y `poetry`.

¿Cómo mantenéis desacoplados los metadatos de enrutamiento respecto al payload en Kafka?

https://github.com/wisrovi/wkafka
