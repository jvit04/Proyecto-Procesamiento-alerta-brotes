
"""
Visio - Productor de reportes epidemiologicos.

Publica datos historicos de dengue y leptospirosis
en el topico casos-reportados.
"""

import csv
from datetime import date

from replay import (
    ROOT,
    argumentos,
    reproducir,
    entero,
    decimal,
    texto
)


DATA_DIR = ROOT / "data" / "candidato_v3"

TOPICO = "casos-reportados"

FUENTES = {
    "dengue": "incidencia_dengue_tasa.csv",
    "leptospirosis": "incidencia_leptospirosis_tasa.csv"
}


def cargar_eventos():

    eventos = []

    for enfermedad, archivo in FUENTES.items():

        ruta = DATA_DIR / archivo

        print(f"Leyendo: {ruta.name}")

        cantidad = 0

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
                        f"Fecha invalida en {archivo}"
                    )

                if not 1 <= se <= 53 or not provincia:
                    raise ValueError(
                        f"Registro invalido en {archivo}"
                    )

                try:
                    date.fromisocalendar(anio, se, 1)
                except ValueError:
                    continue

                evento = {
                    "event_id": (
                        f"v3:casos:{enfermedad}:"
                        f"{anio}:{se}:{provincia}"
                    ),
                    "schema_version": 3,
                    "enfermedad": enfermedad,
                    "anio": anio,
                    "se": se,
                    "provincia": provincia,

                    "tasa_acum": decimal(
                        fila["tasa_acum"]
                    ),

                    "tasa_nueva": decimal(
                        fila["tasa_nueva"]
                    ),

                    "casos_nuevos": decimal(
                        fila.get("casos_nuevos")
                    ),

                    "origen": texto(
                        fila.get("origen")
                    ),

                    "corregido": entero(
                        fila.get("corregido")
                    ),

                    "gap_semanas": entero(
                        fila.get("gap_semanas")
                    ),

                    "simulado": True
                }

                eventos.append(evento)
                cantidad += 1

        print(
            f"  {enfermedad}: "
            f"{cantidad} registros cargados"
        )

    return eventos


def main():

    args = argumentos(
        "Visio - Productor epidemiologico"
    )

    eventos = cargar_eventos()

    reproducir(
        eventos,
        TOPICO,
        args
    )


if __name__ == "__main__":
    main()
