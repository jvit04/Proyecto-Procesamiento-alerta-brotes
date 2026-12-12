
"""
Visio - Motor de reproduccion de datos historicos.

Funciones compartidas por los productores Kafka.
"""

import argparse
import json
import math
import time

from itertools import groupby
from pathlib import Path

from confluent_kafka import Producer


ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "processed"


def entero(valor):
    """Convierte valores enteros, conservando los nulos."""

    if valor is None or str(valor).strip() == "":
        return None

    numero = float(valor)

    if not math.isfinite(numero) or not numero.is_integer():
        raise ValueError(f"Entero invalido: {valor}")

    return int(numero)


def decimal(valor):
    """Convierte valores decimales, conservando los nulos."""

    if valor is None or str(valor).strip() == "":
        return None

    numero = float(valor)

    if not math.isfinite(numero):
        raise ValueError(f"Decimal invalido: {valor}")

    return numero


def texto(valor):
    """Normaliza campos de texto opcionales."""

    if valor is None:
        return None

    valor = str(valor).strip()

    return valor or None


def argumentos(descripcion):
    """Define los parametros comunes de los productores."""

    parser = argparse.ArgumentParser(
        description=descripcion
    )

    parser.add_argument(
        "--broker",
        default="localhost:29092"
    )

    parser.add_argument(
        "--desde",
        type=int,
        default=2025
    )

    parser.add_argument(
        "--hasta",
        type=int,
        default=2026
    )

    parser.add_argument(
        "--se-desde",
        type=int,
        default=1
    )

    parser.add_argument(
        "--se-hasta",
        type=int,
        default=53
    )

    parser.add_argument(
        "--intervalo",
        type=float,
        default=2.0,
        help="Segundos de espera entre semanas"
    )

    parser.add_argument(
        "--limite",
        type=int,
        default=0,
        help="Maximo de eventos; 0 significa sin limite"
    )

    args = parser.parse_args()

    if args.desde > args.hasta:
        parser.error("El rango de anios es invalido")

    if not 1 <= args.se_desde <= args.se_hasta <= 53:
        parser.error("El rango de semanas es invalido")

    if not math.isfinite(args.intervalo) or args.intervalo < 0:
        parser.error("El intervalo debe ser positivo o cero")

    if args.limite < 0:
        parser.error("El limite no puede ser negativo")

    return args


def reproducir(eventos, topico, args):
    """Publica eventos historicos agrupados por semana."""

    seleccionados = [
        evento
        for evento in eventos
        if args.desde <= evento["anio"] <= args.hasta
        and args.se_desde <= evento["se"] <= args.se_hasta
    ]

    seleccionados.sort(
        key=lambda evento: (
            evento["anio"],
            evento["se"],
            evento["provincia"],
            evento.get("enfermedad", "")
        )
    )

    if args.limite:
        seleccionados = seleccionados[:args.limite]

    if not seleccionados:
        raise ValueError(
            "No existen eventos para el periodo seleccionado"
        )

    identificadores = [
        evento["event_id"]
        for evento in seleccionados
    ]

    if len(identificadores) != len(set(identificadores)):
        raise ValueError(
            "Se encontraron identificadores duplicados"
        )

    producer = Producer({
        "bootstrap.servers": args.broker,
        "client.id": f"visio-{topico}",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "snappy",
        "message.timeout.ms": 30000
    })

    confirmados = 0
    errores = 0
    enviados = 0

    def confirmar(error, mensaje):
        nonlocal confirmados, errores

        if error is not None:
            errores += 1
            print(f"ERROR DE ENTREGA: {error}")
        else:
            confirmados += 1

    print("\n========================================")
    print(" VISIO - Reproduccion historica")
    print("========================================")
    print(f"Broker: {args.broker}")
    print(f"Topico: {topico}")
    print(f"Eventos seleccionados: {len(seleccionados)}")
    print(f"Intervalo semanal: {args.intervalo}s")
    print("========================================")

    interrumpido = False
    primera_semana = True

    try:

        grupos = groupby(
            seleccionados,
            key=lambda evento: (
                evento["anio"],
                evento["se"]
            )
        )

        for (anio, se), grupo in grupos:

            if not primera_semana:
                time.sleep(args.intervalo)

            primera_semana = False
            eventos_semana = list(grupo)

            for evento in eventos_semana:

                contenido = json.dumps(
                    evento,
                    ensure_ascii=False,
                    allow_nan=False
                ).encode("utf-8")

                clave = evento["provincia"].encode("utf-8")

                while True:
                    try:
                        producer.produce(
                            topic=topico,
                            key=clave,
                            value=contenido,
                            on_delivery=confirmar
                        )
                        break

                    except BufferError:
                        producer.poll(1)

                enviados += 1
                producer.poll(0)

            pendientes = producer.flush(30)

            print(
                f"[{anio}-SE{se:02d}] "
                f"Eventos: {len(eventos_semana)} | "
                f"Confirmados acumulados: {confirmados}"
            )

            if pendientes or errores:
                raise RuntimeError(
                    "No se pudo confirmar la entrega semanal"
                )

    except KeyboardInterrupt:
        interrumpido = True
        print("\nReproduccion interrumpida por el usuario")

    finally:
        pendientes = producer.flush(30)

        print("\n========================================")
        print(" RESUMEN DE PUBLICACION")
        print("========================================")
        print(f"Topico: {topico}")
        print(f"Seleccionados: {len(seleccionados)}")
        print(f"Enviados: {enviados}")
        print(f"Confirmados: {confirmados}")
        print(f"Errores: {errores}")
        print(f"Pendientes: {pendientes}")
        print("========================================")

    if errores or pendientes or confirmados != enviados:
        raise RuntimeError(
            "La publicacion no se completo correctamente"
        )

    if interrumpido:
        print("Estado: INTERRUMPIDO")
    else:
        print("Estado: COMPLETADO")
