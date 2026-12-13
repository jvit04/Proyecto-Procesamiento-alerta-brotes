
"""
VISIO - Auditoria de datos actualizados.
No modifica los datasets.
"""

import csv
import math
from collections import Counter
from datetime import date
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
DATOS = RAIZ / "data" / "processed_v2"

DATASETS = {
    "incidencia_dengue_tasa.csv": [
        "anio", "se", "provincia"
    ],
    "incidencia_leptospirosis_tasa.csv": [
        "anio", "se", "provincia"
    ],
    "clima_provincias_semanal.csv": [
        "anio", "se", "provincia"
    ],
    "agua_estancada_semanal.csv": [
        "anio", "se", "provincia"
    ],
    "agua_estancada_ecuador.csv": [
        "anio", "mes", "provincia"
    ],
    "lluvia_chirps_semanal.csv": [
        "anio", "se", "provincia"
    ],
    "densidad_provincias.csv": [
        "provincia"
    ],
    "serie_etiquetada.csv": [
        "anio", "se", "provincia"
    ],
    "serie_etiquetada_leptospirosis.csv": [
        "anio", "se", "provincia"
    ],
}

VARIABLES = [
    "tasa_nueva",
    "lluvia_mm",
    "lluvia_mm_chirps",
    "temp_media",
    "humedad",
    "agua_pct",
    "pct_agua",
    "densidad",
    "poblacion",
]


def leer(nombre):
    with (DATOS / nombre).open(
        encoding="utf-8-sig", newline=""
    ) as archivo:
        return list(csv.DictReader(archivo))


def numero(valor):
    try:
        n = float(valor)
        return n if math.isfinite(n) else None
    except (ValueError, TypeError):
        return None


def auditar(nombre, claves):
    filas = leer(nombre)
    print("\n" + "=" * 65)
    print(nombre)
    print("=" * 65)

    if not filas:
        print("Dataset vacio")
        return

    identificadores = Counter()
    invalidas = Counter()
    provincias = set()
    nulas = 0

    for fila in filas:
        clave = tuple(
            str(fila.get(c) or "").strip().upper()
            for c in claves
        )

        identificadores[clave] += 1

        if not all(clave):
            nulas += 1

        provincias.add(
            fila.get("provincia", "").strip().upper()
        )

        if "anio" in fila and "se" in fila:
            try:
                date.fromisocalendar(
                    int(fila["anio"]),
                    int(fila["se"]),
                    1
                )
            except (ValueError, TypeError):
                invalidas[
                    (fila["anio"], fila["se"])
                ] += 1

    print("Registros:", len(filas))
    print("Provincias:", len(provincias))
    print("Claves nulas:", nulas)
    print("Claves duplicadas:", sum(
        1 for n in identificadores.values() if n > 1
    ))
    print("Semanas incompatibles ISO:",
          sum(invalidas.values()))

    for clave, cantidad in invalidas.items():
        print(" ", clave, cantidad)

    if "anio" in filas[0]:
        print("Registros por anio:",
              dict(sorted(Counter(
                  r["anio"] for r in filas
              ).items())))

    print("\nCalidad de variables:")

    for variable in VARIABLES:
        if variable not in filas[0]:
            continue

        valores = [
            numero(r.get(variable)) for r in filas
        ]
        validos = [
            v for v in valores if v is not None
        ]

        print(f"  {variable}:")
        print("    Faltantes o invalidos:",
              len(filas) - len(validos))
        print("    Ceros:",
              sum(v == 0 for v in validos))

        if validos:
            print("    Minimo:", min(validos))
            print("    Maximo:", max(validos))

    if "fuente_lluvia" in filas[0]:
        print("\nFuentes de precipitacion:")
        fuentes = Counter(
            r.get("fuente_lluvia") or "DESCONOCIDA"
            for r in filas
        )
        for fuente, n in fuentes.items():
            print(f"  {fuente}: {n} "
                  f"({100*n/len(filas):.2f}%)")

    if "particion" in filas[0]:
        print("\nParticiones:")
        print(dict(Counter(
            r["particion"] for r in filas
        )))

    if "brote" in filas[0]:
        print("\nEtiquetas por anio:")
        conteo = Counter(
            (r["anio"], r["brote"]) for r in filas
        )
        for clave, n in sorted(conteo.items()):
            print(" ", clave, n)


def main():
    print("VISIO - AUDITORIA DATASETS V2")
    print("Directorio:", DATOS)

    for nombre, claves in DATASETS.items():
        auditar(nombre, claves)

    print("\n" + "=" * 65)
    print("AUDITORIA COMPLETADA")
    print("Modo: SOLO LECTURA")
    print("=" * 65)


if __name__ == "__main__":
    main()
