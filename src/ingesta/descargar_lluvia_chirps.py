# -*- coding: utf-8 -*-
"""
descargar_lluvia_chirps.py
==========================
Baja la LLUVIA DIARIA de CHIRPS por provincia (2020-2026) y la agrega a semana
epidemiologica, usando la API de Earth Engine. Es la fuente oficial del examen
para lluvia satelital (seccion 3.2: UCSB CHIRPS DAILY).

Metodo: para cada (provincia, mes) hace una llamada pequena a Earth Engine
(reduceRegion diario solo dentro de ese poligono). Luego agrega las lluvias
diarias a semana ISO. Esto evita el error "Response size exceeds limit" que
aparece cuando se piden las 24 provincias x 30 dias en una sola respuesta.

Salida: data/processed/lluvia_chirps_semanal.csv
    columnas: anio, se, provincia, lluvia_mm_chirps, dias

Reanudable: si el CSV ya existe, salta las (provincia, mes) cuyo mes del
calendario ya tiene datos. Si falla a mitad, vuelve a correr y continua.

Requiere haber hecho una sola vez:  python -c "import ee; ee.Authenticate()"
Uso:
    py -3 src/ingesta/descargar_lluvia_chirps.py
"""
import csv
import os
import sys
import time
import datetime as dt
from collections import defaultdict

import ee

PROYECTO = "crack-saga-320514"
DESTINO = os.path.join(os.path.dirname(__file__), "..", "..",
                       "data", "processed", "lluvia_chirps_semanal.csv")
PROGRESO = os.path.join(os.path.dirname(__file__), "..", "..",
                        "data", "processed", "lluvia_chirps_progreso.csv")

try:
    ee.Initialize(project=PROYECTO)
except Exception:
    ee.Initialize()
print("Earth Engine inicializado.", flush=True)

PROVS_FC = ee.FeatureCollection("FAO/GAUL/2015/level1") \
             .filter(ee.Filter.eq("ADM0_NAME", "Ecuador"))
CHIRPS = ee.ImageCollection("UCSB-CHG/CHIRPS/DAILY")


def nombres_provincias():
    info = PROVS_FC.aggregate_array("ADM1_NAME").getInfo()
    return sorted(set(info))


def lluvia_prov_mes(prov_name, anio, mes):
    """Devuelve lista de (fecha_iso, mm_lluvia) para esa provincia ese mes."""
    ini = ee.Date.fromYMD(anio, mes, 1)
    fin = ini.advance(1, "month")
    prov = PROVS_FC.filter(ee.Filter.eq("ADM1_NAME", prov_name)).first()
    geom = prov.geometry()
    col = CHIRPS.filterDate(ini, fin)

    def resumen(img):
        fecha = ee.Date(img.get("system:time_start")).format("YYYY-MM-dd")
        v = img.reduceRegion(
            reducer=ee.Reducer.mean(),
            geometry=geom,
            scale=5000,
            maxPixels=1e9,
        )
        return ee.Feature(None, {"fecha": fecha,
                                 "mm": v.get("precipitation")})

    info = col.map(resumen).getInfo()
    filas = []
    for f in info["features"]:
        p = f["properties"]
        fecha = p.get("fecha")
        val = p.get("mm")
        if fecha is None or val is None:
            continue
        filas.append((fecha, float(val)))
    return filas


def leer_previo():
    """Recupera lo ya hecho desde el CSV de progreso."""
    por_sem = defaultdict(lambda: {"lluvia": 0.0, "dias": 0})
    hechos = set()  # (prov, anio, mes) ya resueltos
    if not os.path.exists(PROGRESO):
        return por_sem, hechos
    with open(PROGRESO, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            prov = r["provincia"].upper()
            anio = int(r["anio"])
            se = int(r["se"])
            mm = float(r["lluvia_mm_chirps"])
            dias = int(r["dias"])
            k = (anio, se, prov)
            por_sem[k]["lluvia"] += mm
            por_sem[k]["dias"] += dias
            hechos.add((prov, int(r["anio_mes"][:4]), int(r["anio_mes"][5:7])))
    return por_sem, hechos


def main():
    os.makedirs(os.path.dirname(DESTINO), exist_ok=True)
    provincias = nombres_provincias()
    print(f"Provincias: {len(provincias)}", flush=True)

    por_sem, hechos = leer_previo()
    if hechos:
        print(f"Reanudando: {len(hechos)} (prov,mes) ya resueltos", flush=True)

    meses = [(a, m) for a in range(2020, 2027) for m in range(1, 13)]
    total = len(provincias) * len(meses)
    hecho = 0
    t0 = time.time()

    # Escribimos un CSV de progreso por (prov, mes) para que sea reanudable.
    nuevo = not os.path.exists(PROGRESO)
    prog_fh = open(PROGRESO, "a", newline="", encoding="utf-8")
    prog_w = csv.DictWriter(prog_fh, fieldnames=[
        "provincia", "anio_mes", "anio", "se", "lluvia_mm_chirps", "dias",
    ])
    if nuevo:
        prog_w.writeheader()

    for prov in provincias:
        for a, m in meses:
            hecho += 1
            if (prov.upper(), a, m) in hechos:
                continue
            etiqueta = f"{a}-{m:02d}"
            try:
                filas = lluvia_prov_mes(prov, a, m)
            except Exception as e:
                print(f"[{hecho}/{total}] {prov[:20]:20s} {etiqueta} "
                      f"FALLO: {str(e)[:70]}", flush=True)
                time.sleep(2)
                continue
            # Acumula por semana ISO.
            buckets = defaultdict(lambda: {"lluvia": 0.0, "dias": 0})
            for fecha, val in filas:
                iso = dt.date.fromisoformat(fecha).isocalendar()
                k = (iso[0], iso[1])
                buckets[k]["lluvia"] += val
                buckets[k]["dias"] += 1
            # Guarda al CSV de progreso Y acumula en memoria.
            for (anio, se), v in buckets.items():
                por_sem[(anio, se, prov.upper())]["lluvia"] += v["lluvia"]
                por_sem[(anio, se, prov.upper())]["dias"] += v["dias"]
                prog_w.writerow({
                    "provincia": prov.upper(),
                    "anio_mes": etiqueta,
                    "anio": anio, "se": se,
                    "lluvia_mm_chirps": round(v["lluvia"], 2),
                    "dias": v["dias"],
                })
            prog_fh.flush()
            if hecho % 20 == 0 or hecho == 1:
                dt_s = time.time() - t0
                eta = dt_s / hecho * (total - hecho)
                print(f"[{hecho}/{total}] {prov[:20]:20s} {etiqueta} OK "
                      f"({len(filas)} dias) ~ETA {eta/60:.1f} min",
                      flush=True)

    prog_fh.close()

    # CSV final consolidado.
    filas_out = []
    for (anio, se, prov), v in sorted(por_sem.items()):
        filas_out.append({
            "anio": anio, "se": se, "provincia": prov,
            "lluvia_mm_chirps": round(v["lluvia"], 1),
            "dias": v["dias"],
        })
    with open(DESTINO, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["anio", "se", "provincia",
                                           "lluvia_mm_chirps", "dias"])
        w.writeheader()
        w.writerows(filas_out)
    print(f"\nLISTO: {len(filas_out)} filas -> {DESTINO}", flush=True)


if __name__ == "__main__":
    main()
