"""
consumidor_alertas.py
=====================
Puente Kafka -> dashboard (requisito 4.6 + entregable 4).

Consume el topico 'alertas-riesgo' que publica el Spark Streaming, mantiene
en memoria la ULTIMA alerta por provincia y, cada vez que llega un lote, lo
escribe atomicamente en dashboard/assets/alertas_live.json. El dashboard,
cuando detecta ese archivo, lo lee con fetch cada 5 segundos y actualiza
el mapa en vivo.

Sin servidor web ni WebSocket: el archivo se recrea completo cada vez que
llega una alerta, asi funciona abriendo index.html directo (file://). El
indicador en vivo del dashboard solo necesita leer un JSON pequeno.

Ejecucion:
    docker exec spark-master python3 /app/src/streaming/consumidor_alertas.py
"""
import json
import os
import signal
import sys
import time

from kafka import KafkaConsumer

BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
TOPICO = "alertas-riesgo"
DESTINO = "/app/dashboard/assets/alertas_live.json"

ultimo = {"generado": None, "semana": None, "provincias": {}}


def escribir_atomico(ruta, obj):
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    tmp = ruta + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False)
    os.replace(tmp, ruta)


def cerrar(*_):
    escribir_atomico(DESTINO, ultimo)
    print("\n[consumidor] cerrado. Ultimo JSON salvado en", DESTINO)
    sys.exit(0)


signal.signal(signal.SIGTERM, cerrar)
signal.signal(signal.SIGINT, cerrar)


def main():
    consumidor = KafkaConsumer(
        TOPICO,
        bootstrap_servers=BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="dashboard-live",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    print(f"[consumidor] escuchando '{TOPICO}' en {BROKER} ...")
    ultima_escritura = 0
    for m in consumidor:
        a = m.value
        prov = a.get("provincia")
        if not prov:
            continue
        ultimo["provincias"][prov] = {
            "anio": a.get("anio"),
            "se": a.get("se"),
            "prob_brote": a.get("prob_brote"),
            "nivel": a.get("nivel"),
            "alerta": a.get("alerta"),
            "umbral": a.get("umbral"),
            "ts": a.get("ts"),
        }
        semana = (a.get("anio"), a.get("se"))
        if ultimo["semana"] is None or semana > tuple(ultimo["semana"]):
            ultimo["semana"] = list(semana)
        # escribe en el disco como mucho 2 veces por segundo (evita rozar)
        ahora = time.time()
        if ahora - ultima_escritura >= 0.5:
            ultimo["generado"] = int(ahora * 1000)
            escribir_atomico(DESTINO, ultimo)
            ultima_escritura = ahora


if __name__ == "__main__":
    main()
