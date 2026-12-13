
"""
Visio - Productor de reportes climaticos.

Publica datos historicos de precipitacion
y temperatura en el topico clima.
"""

import csv
from datetime import date

from replay import (
    ROOT,
    argumentos,
    reproducir,
    entero,
    decimal
)


DATA_DIR = ROOT / "data" / "processed_v2"

TOPICO = "clima"
ARCHIVO = "clima_provincias_semanal.csv"


def cargar_eventos():

    ruta = DATA_DIR / ARCHIVO

    eventos = []

    print(f"Leyendo: {ruta.name}")

    with ruta.open(
        encoding="utf-8-sig",
        newline=""
    ) as csvfile:

        lector = csv.DictReader(csvfile)

        for fila in lector:

            anio = entero(fila["anio"])
            se = entero(fila["se"])
            provincia = fila["provincia"].strip().upper()

            if anio is None or se is None:
                raise ValueError(
                    "Registro climatico sin fecha"
                )

            if not 1 <= se <= 53 or not provincia:
                raise ValueError(
                    "Registro climatico invalido"
                )

            try:
                date.fromisocalendar(anio, se, 1)
            except ValueError:
                continue

            evento = {
                "event_id": (
                    f"v2:clima:{anio}:{se}:{provincia}"
                ),
                "schema_version": 2,
                "anio": anio,
                "se": se,
                "provincia": provincia,

                "lluvia_mm": decimal(
                    fila["lluvia_mm"]
                ),

                "temp_media": decimal(
                    fila["temp_media"]
                ),

                "dias": entero(
                    fila["dias"]
                ),

                "humedad": decimal(fila["humedad"]),
                "fuente_lluvia": fila["fuente_lluvia"],
                "simulado": True
            }

            eventos.append(evento)

    print(
        f"Registros climaticos cargados: "
        f"{len(eventos)}"
    )

    return eventos


def main():

    args = argumentos(
        "Visio - Productor climatico"
    )

    eventos = cargar_eventos()

    reproducir(
        eventos,
        TOPICO,
        args
    )


if __name__ == "__main__":
    main()
