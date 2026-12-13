# -*- coding: utf-8 -*-
"""
integrar_chirps.py
==================
Usa la lluvia CHIRPS (fuente satelital oficial del examen, 3.2) como la
lluvia_mm "autoritativa" del clima. Deja intactas temperatura y humedad de
Open-Meteo (CHIRPS solo trae lluvia). Donde CHIRPS no tiene dato, se queda
la lluvia de Open-Meteo como respaldo, marcando la fuente en una columna.

Entradas:
    data/processed/clima_provincias_semanal.csv   (Open-Meteo)
    data/processed/lluvia_chirps_semanal.csv      (CHIRPS; opcional)

Salida (sobrescribe clima_provincias_semanal.csv):
    anio, se, provincia, lluvia_mm, temp_media, dias, humedad, fuente_lluvia

Uso:
    py -3 src/procesamiento/integrar_chirps.py
"""
import csv
import os
from pathlib import Path
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"


def main():
    clima_path = PROC / "clima_provincias_semanal.csv"
    chirps_path = PROC / "lluvia_chirps_semanal.csv"

    if not clima_path.exists():
        print("No existe clima_provincias_semanal.csv; nada que hacer.")
        return

    filas = []
    with clima_path.open(encoding="utf-8") as f:
        filas = list(csv.DictReader(f))

    chirps = {}
    if chirps_path.exists():
        with chirps_path.open(encoding="utf-8") as f:
            for r in csv.DictReader(f):
                k = (int(r["anio"]), int(r["se"]), r["provincia"].upper())
                chirps[k] = float(r["lluvia_mm_chirps"] or 0)

    sust = 0
    salida = []
    for r in filas:
        anio = int(float(r["anio"]))
        se = int(float(r["se"]))
        prov = r["provincia"].upper()
        lluv_om = float(r.get("lluvia_mm") or 0)
        c = chirps.get((anio, se, prov))
        if c is not None:
            lluv = c
            fuente = "CHIRPS"
            sust += 1
        else:
            lluv = lluv_om
            fuente = "Open-Meteo"
        salida.append({
            "anio": anio, "se": se, "provincia": r["provincia"],
            "lluvia_mm": round(lluv, 1),
            "temp_media": r.get("temp_media"),
            "dias": r.get("dias"),
            "humedad": r.get("humedad"),
            "fuente_lluvia": fuente,
        })

    with clima_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia",
                                          "lluvia_mm", "temp_media", "dias",
                                          "humedad", "fuente_lluvia"])
        w.writeheader()
        w.writerows(salida)

    print(f"Filas clima: {len(salida)}")
    print(f"Semanas con lluvia de CHIRPS: {sust}  (resto: Open-Meteo)")
    print(f"Guardado: {clima_path}")


if __name__ == "__main__":
    main()
