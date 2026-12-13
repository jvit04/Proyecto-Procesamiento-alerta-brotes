# -*- coding: utf-8 -*-
"""
Genera assets/casos_lluvia.json con la serie semanal real de TASA de enfermedad y
LLUVIA por provincia, para la gráfica "casos vs. lluvia" del dashboard (requisito 4.6).

Para cada enfermedad se elige el año con más incidencia (el más ilustrativo del rezago
lluvia -> casos). Estructura:
  { "dengue": {"anio": 2024, "prov": {"GUAYAS": [[se, tasa, lluvia], ...]}}, "leptospirosis": {...} }

Datos reales (no simulados): serie_etiquetada*.csv + clima_provincias_semanal.csv.
"""
import csv
import json
import os
from collections import defaultdict

BASE = os.path.dirname(__file__)
PROC = os.path.join(BASE, "..", "data", "processed")


def leer(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def cargar_clima():
    clima = {}  # (anio, se, prov) -> lluvia
    for r in leer(os.path.join(PROC, "clima_provincias_semanal.csv")):
        clima[(int(r["anio"]), int(r["se"]), r["provincia"])] = float(r["lluvia_mm"])
    return clima


def construir(serie_csv, clima):
    filas = leer(os.path.join(PROC, serie_csv))
    # año con mayor incidencia total
    por_anio = defaultdict(float)
    for r in filas:
        por_anio[int(r["anio"])] += float(r["tasa_nueva"])
    anio = max(por_anio, key=por_anio.get)

    prov = defaultdict(list)
    for r in filas:
        if int(r["anio"]) != anio:
            continue
        se = int(r["se"])
        p = r["provincia"]
        lluvia = clima.get((anio, se, p), 0.0)
        prov[p].append([se, round(float(r["tasa_nueva"]), 2), round(lluvia, 1)])
    for p in prov:
        prov[p].sort(key=lambda x: x[0])
    return {"anio": anio, "prov": dict(prov)}


def main():
    clima = cargar_clima()
    data = {
        "dengue": construir("serie_etiquetada.csv", clima),
        "leptospirosis": construir("serie_etiquetada_leptospirosis.csv", clima),
    }
    destino = os.path.join(BASE, "assets", "casos_lluvia.json")
    with open(destino, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    for k, v in data.items():
        print(f"{k}: año {v['anio']}, {len(v['prov'])} provincias")
    print("guardado:", destino)


if __name__ == "__main__":
    main()
