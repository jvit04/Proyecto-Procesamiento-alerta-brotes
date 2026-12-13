"""
productor_clima.py
==================
Productor Kafka #2 (requisito 4.3 y 3.3): publica las LECTURAS CLIMATICAS
(Open-Meteo/CHIRPS) semana a semana en el topico 'clima', simulando el
flujo en vivo. El examen (3.3) sugiere Open-Meteo como fuente del productor
climatico; si CHIRPS esta disponible, su lluvia va en la misma columna.

Esquema del mensaje:
    {anio, se, provincia, lluvia_mm, temp_media, humedad, agua_pct, ts}

El 'agua_pct' (Sentinel-1) se adjunta aqui mismo para evitar un tercer
productor. El streaming hace join con los casos por (anio, se, provincia).

Uso dentro del contenedor:
    docker exec spark-master python3 /app/src/streaming/productor_clima.py \\
        --desde 2025 --pausa 0.12
"""
import argparse
import csv
import json
import os
import time
from collections import defaultdict

from kafka import KafkaProducer

PROC_DIR = "/app/data/processed"
TOPICO = "clima"


def leer_csv(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--clima", default=f"{PROC_DIR}/clima_provincias_semanal.csv")
    ap.add_argument("--agua", default=f"{PROC_DIR}/agua_estancada_semanal.csv")
    ap.add_argument("--desde", type=int, default=2025)
    ap.add_argument("--pausa", type=float, default=0.15)
    ap.add_argument("--broker",
                    default=os.environ.get("KAFKA_BROKER", "kafka:9092"))
    args = ap.parse_args()

    clima = leer_csv(args.clima)
    # (anio, se, provincia) -> fila clima
    por_clave = {}
    for r in clima:
        if int(float(r["anio"])) < args.desde:
            continue
        por_clave[(int(float(r["anio"])), int(float(r["se"])), r["provincia"])] = r

    # agua estancada: la enriquece
    agua = defaultdict(float)
    if os.path.exists(args.agua):
        for r in leer_csv(args.agua):
            if int(float(r["anio"])) < args.desde:
                continue
            k = (int(float(r["anio"])), int(float(r["se"])), r["provincia"])
            try:
                agua[k] = float(r.get("agua_pct") or 0)
            except ValueError:
                pass

    claves = sorted(por_clave.keys())  # cronologico por anio, se, provincia

    prod = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    print(f"[clima] emitiendo {len(claves)} registros -> '{TOPICO}' "
          f"(broker {args.broker}) desde {args.desde}")

    semana_actual = None
    enviados = 0
    for k in claves:
        anio, se, prov = k
        r = por_clave[k]
        msg = {
            "anio": anio, "se": se, "provincia": prov,
            "lluvia_mm": float(r.get("lluvia_mm") or 0),
            "temp_media": float(r.get("temp_media") or 0),
            "humedad": float(r.get("humedad") or 0),
            "agua_pct": float(agua.get(k, 0.0)),
            "ts": int(time.time() * 1000),
        }
        clave_msg = f"{prov}-{anio}-{se}"
        prod.send(TOPICO, key=clave_msg, value=msg)
        enviados += 1

        sem = (anio, se)
        if sem != semana_actual:
            if semana_actual is not None:
                prod.flush()
                time.sleep(args.pausa)
            semana_actual = sem
            print(f"  -> {anio}-SE{se:02d}")

    prod.flush()
    prod.close()
    print(f"[clima] listo: {enviados} mensajes publicados en '{TOPICO}'.")


if __name__ == "__main__":
    main()
