"""
agua_semanal.py
===============
Convierte el AGUA ESTANCADA de MENSUAL (como la baja Earth Engine) a SEMANAL, para poder
cruzarla con la serie de enfermedad (que va por semana epidemiológica).

Regla: cada semana epidemiológica (ISO) toma el % de agua del MES al que pertenece su jueves
(día central de la semana ISO). Los nombres de provincia se pasan a MAYÚSCULAS para que
coincidan con los de la serie de enfermedad.

Entrada : data/processed/agua_estancada_ecuador.csv  (provincia, anio, mes, pct_agua, n_img)
Salida  : data/processed/agua_estancada_semanal.csv   (anio, se, provincia, agua_pct)

Uso:
    py -3 src/procesamiento/agua_semanal.py
"""
import csv
import datetime as dt
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"
SALTAR = {"ZONA NO DELIMITADA"}   # no es una provincia de la serie de enfermedad


def main():
    # agua[(PROV, anio, mes)] = pct
    agua = {}
    provincias = set()
    with (PROC / "agua_estancada_ecuador.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            prov = r["provincia"].strip().upper()
            if prov in SALTAR:
                continue
            try:
                pct = float(r["pct_agua"]) if r["pct_agua"] not in ("", "nan", None) else 0.0
            except ValueError:
                pct = 0.0
            agua[(prov, int(r["anio"]), int(r["mes"]))] = round(pct, 4)
            provincias.add(prov)

    filas = []
    for anio in range(2020, 2027):
        for se in range(1, 54):
            try:
                jueves = dt.date.fromisocalendar(anio, se, 4)   # día central de la semana ISO
            except ValueError:
                continue    # esa semana no existe ese año (p. ej. 53)
            for prov in provincias:
                pct = agua.get((prov, jueves.year, jueves.month))
                if pct is None:
                    continue
                filas.append({"anio": anio, "se": se, "provincia": prov, "agua_pct": pct})

    filas.sort(key=lambda r: (r["anio"], r["se"], r["provincia"]))
    salida = PROC / "agua_estancada_semanal.csv"
    with salida.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "agua_pct"])
        w.writeheader()
        w.writerows(filas)

    print(f"Guardado: {salida.relative_to(RAIZ)}")
    print(f"Filas (provincia-semana): {len(filas)}   Provincias: {len(provincias)}")


if __name__ == "__main__":
    main()
