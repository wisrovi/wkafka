Headers Estructurados y Escalado de Particiones en Kafka con Python y WKafka

Meter trace IDs dentro del cuerpo JSON acopla los metadatos de enrutamiento al esquema de negocio, y aprovisionar particiones manualmente frena despliegues con múltiples consumidores.

En WKafka (v1.5.2, MIT, construido sobre kafka-python-ng ^2.2.2), los headers de mensaje, las claves de partición y el escalado automático de particiones del topic son primitivas nativas en productores, consumidores y Dead Letter Queues.

Capacidades clave verificadas:
- Headers nativos con diccionarios al enviar y consumir: Producer send(..., headers={...}) y Consumer msg.headers decodifican metadatos junto a msg.topic, msg.offset y msg.key sin alterar tu payload.
- Headers diagnósticos automáticos en DLQ: Los mensajes fallidos añaden automáticamente x-error-message, x-original-topic y x-original-offset en los headers de la Dead Letter Queue.
- Escalado automático de particiones del topic: Activar partition_scale=True escala las particiones del topic en el broker mediante KafkaAdminClient.create_partitions() para igualar los handlers registrados junto con ejecución background=True.

Instala y prueba:
pip install wkafka

from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", partition_scale=True)

@kafka.consumer(topic="orders", format="json")
def on_order(msg):
    print(msg.topic, msg.offset, msg.key, msg.headers, msg.value)

with kafka.producer() as p:
    p.send(topic="orders", key="tenant-42", value={"total": 99.5}, headers={"trace_id": "abc-123"}, format="json")

kafka.run_consumers()

Límites honestos: Requiere un broker Apache Kafka o KRaft activo (Docker Compose incluido en enviroment/), partition_scale=True modifica el número de particiones del topic en el broker vía KafkaAdminClient (recuerda que en Kafka las particiones no pueden reducirse tras ampliarse), y los tests unitarios locales requieren kafka-python-ng y poetry.

¿Envías tus trace IDs y metadatos de tenant en headers de Kafka o dentro del JSON?

https://github.com/wisrovi/wkafka

#Python #ApacheKafka #DataEngineering #OpenSource #WisroviSuite
