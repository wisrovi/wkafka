Deja de escribir boilerplate de Apache Kafka en Python: un decorador es suficiente

Escribir bucles manuales con poll(), serializadores de bytes, gestión de heartbeats y cierre de sockets en cada microservicio Kafka frena a cualquier equipo.

WKafka (v1.5.2, MIT) envuelve kafka-python-ng en una API limpia basada en decoradores con 5 serializadores nativos (JSON, YAML, imágenes OpenCV/Pillow, archivos binarios y Pydantic v1/v2):

from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", dynamic_group_id=True)

@kafka.consumer(topic="analytics", format="json")
def on_event(msg):
    print(msg.value)

Tres capacidades verificadas desde el primer minuto:
1. 17 suites de ejemplos reproducibles que cubren productores, commits manuales, reintentos con DLQ y handlers asíncronos.
2. Cero caídas de heartbeat en tareas ML largas mediante background=True (ThreadPoolExecutor) y partition_scale=True.
3. Offloading opcional Claim-Check con WRedis que reduce frames 1080p en el bróker de 106.0 KB a 166 bytes (99.85% de reducción).

Trade-off técnico transparente: WKafka requiere un bróker Apache Kafka / KRaft (Docker Compose incluido en enviroment/) y el modo Claim-Check requiere Redis.

Desliza la guía técnica de 7 diapositivas adjunta para ver la arquitectura y el flujo de serialización.

¿Qué boilerplate de Kafka eliminarías primero en tus servicios Python?

Pruébalo en 10s: pip install wkafka
GitHub (MIT): https://github.com/wisrovi/wkafka

#Python #ApacheKafka #DataEngineering #OpenSource #WisroviSuite
