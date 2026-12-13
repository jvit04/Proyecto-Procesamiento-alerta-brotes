"""
productor_casos.py
==================
Productor Kafka #1 (requisito 4.3): "reproduce los datos histo-
ricos de casos como si llegaran en tiempo real".

Lee la serie semanal del MSP (data/processed/incidencia_dengue_tasa.csv) y
publica cada registro provincia-semana en el topico 'casos-reportados', en
orden cronologico, haciendo una PAUSA al terminar cada semana. Asi el stack
Kafka->Spark Streaming recibe los datos con el ritmo semanal real.

El mensaje trae SOLO lo que el MSP publica: provincia, semana y tasa de
incidencia. El resto (clima, agua estancada, densidad) llega por otro
productor o se calcula en el streaming (ver streaming_riesgo.py).

Uso dentro del contenedor:
    docker exec spark-master python3 /app/src/streaming/productor_casos.py \\
        --desde 2025 --pausa 0.12
Parametros:
    --fuente    archivo a reproducir (default: incidencia_dengue_tasa.csv)
    --desde     anio desde el que se emite (default 2025: el periodo "actual")
    --pausa     segundos de espera al cambiar de semana (default 0.15)
    --broker    kafka:9092 (en el contenedor) o localhost:29092 (desde Windows)
"""
import argparse
import csv
import json
import os
import time

from kafka import KafkaProducer

PROC_DIR = "/app/data/processed"
TOPICO = "casos-reportados"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fuente", default=f"{PROC_DIR}/incidencia_dengue_tasa.csv")
    ap.add_argument("--desde", type=int, default=2025)
    ap.add_argument("--pausa", type=float, default=0.15)
    ap.add_argument("--broker",
                    default=os.environ.get("KAFKA_BROKER", "kafka:9092"))
    args = ap.parse_args()

    with open(args.fuente, encoding="utf-8") as f:
        filas = [r for r in csv.DictReader(f)
                 if int(float(r["anio"])) >= args.desde]
    filas.sort(key=lambda r: (int(float(r["anio"])),
                               int(float(r["se"])), r["provincia"]))

    prod = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    print(f"[casos] emitiendo {len(filas)} registros -> '{TOPICO}' "
          f"(broker {args.broker}) desde {args.desde}")

    semana_actual = None
    enviados = 0
    for r in filas:
        msg = {
            "anio": int(float(r["anio"])),
            "se": int(float(r["se"])),
            "provincia": r["provincia"],
            "tasa_nueva": float(r["tasa_nueva"]),
            "origen": r.get("origen", ""),
            "ts": int(time.time() * 1000),
        }
        clave = f"{msg['provincia']}-{msg['anio']}-{msg['se']}"
        prod.send(TOPICO, key=clave, value=msg)
        enviados += 1

        sem = (msg["anio"], msg["se"])
        if sem != semana_actual:
            if semana_actual is not None:
                prod.flush()
                time.sleep(args.pausa)
            semana_actual = sem
            print(f"  -> {msg['anio']}-SE{msg['se']:02d}")

    prod.flush()
    prod.close()
    print(f"[casos] listo: {enviados} mensajes publicados en '{TOPICO}'.")


if __name__ == "__main__":
    main()
