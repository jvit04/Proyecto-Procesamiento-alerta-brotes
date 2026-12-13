# -*- coding: utf-8 -*-
"""
descargar_agua_ee.py
====================
Baja el % de AGUA ESTANCADA por provincia y mes (2020-2026) usando la API de Python de
Earth Engine, directo a la máquina (sin exportar a Drive ni usar la cola de Tasks).

Método: Sentinel-1 (radar VH) -> agua = señal baja (< -20 dB), restando el agua permanente
(JRC). Para cada mes se calcula el % de área de cada provincia con agua estancada
(reduceRegions) y se trae el resultado con getInfo() -> llamadas chicas y confiables.

Requiere haber hecho antes, una sola vez:  python -c "import ee; ee.Authenticate()"

Salida: data/processed/agua_estancada_ecuador.csv  (provincia, anio, mes, pct_agua, n_img)
"""
import csv
import os
import time

import ee

PROYECTO = "crack-saga-320514"
ESCALA = 500
UMBRAL = -20
DESTINO = os.path.join(os.path.dirname(__file__), "..", "..",
                       "data", "processed", "agua_estancada_ecuador.csv")

try:
    ee.Initialize(project=PROYECTO)
except Exception:
    ee.Initialize()
print("Earth Engine inicializado.")

ec = ee.FeatureCollection("FAO/GAUL/2015/level1") \
       .filter(ee.Filter.eq("ADM0_NAME", "Ecuador"))
permanente = ee.Image("JRC/GSW1_4/GlobalSurfaceWater") \
               .select("occurrence").gt(50).unmask(0)
s1 = ee.ImageCollection("COPERNICUS/S1_GRD") \
       .filterBounds(ec) \
       .filter(ee.Filter.eq("instrumentMode", "IW")) \
       .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH")) \
       .select("VH")


def agua_mes(anio, mes):
    ini = ee.Date.fromYMD(anio, mes, 1)
    col = s1.filterDate(ini, ini.advance(1, "month"))
    n = col.size()  # servidor; se adjunta a cada fila sin una llamada extra
    agua = col.mean().lt(UMBRAL).And(permanente.Not()).unmask(0)
    stats = agua.multiply(100).reduceRegions(
        collection=ec, reducer=ee.Reducer.mean(), scale=ESCALA, tileScale=16)
    stats = stats.map(lambda f: f.set("n_img", n))
    info = stats.getInfo()
    filas = []
    for f in info["features"]:
        p = f["properties"]
        filas.append((p.get("ADM1_NAME"), anio, mes, p.get("mean"), p.get("n_img")))
    return filas


PROVINCIAS_ESPERADAS = 25  # un mes "completo" trae las 25 regiones de la FC


def cargar_previos(path):
    """Lee el CSV existente y devuelve (meses_completos, filas_a_conservar).
    Un mes se considera completo si ya tiene las 25 regiones; los meses a medias
    (por una interrupción) se descartan y se vuelven a bajar."""
    if not os.path.exists(path):
        return set(), []
    conteo, filas = {}, []
    with open(path, newline="", encoding="utf-8") as fh:
        r = csv.reader(fh)
        next(r, None)  # encabezado
        for row in r:
            if len(row) < 3:
                continue
            try:
                clave = (int(row[1]), int(row[2]))
            except ValueError:
                continue
            conteo[clave] = conteo.get(clave, 0) + 1
            filas.append(row)
    completos = {k for k, c in conteo.items() if c >= PROVINCIAS_ESPERADAS}
    filas_ok = [row for row in filas if (int(row[1]), int(row[2])) in completos]
    return completos, filas_ok


def main():
    os.makedirs(os.path.dirname(DESTINO), exist_ok=True)
    completos, filas_ok = cargar_previos(DESTINO)
    meses = [(a, m) for a in range(2020, 2027) for m in range(1, 13)]
    total = len(meses)
    with open(DESTINO, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["provincia", "anio", "mes", "pct_agua", "n_img"])
        for row in filas_ok:          # conserva lo ya bajado
            w.writerow(row)
        fh.flush()
        if completos:
            print(f"Reanudando: {len(completos)} meses ya completos, se omiten.", flush=True)
        ok = len(completos)
        for i, (a, m) in enumerate(meses, 1):
            if (a, m) in completos:
                print(f"[{i}/{total}] {a}-{m:02d}  ->  ya estaba, omitido", flush=True)
                continue
            intento = 0
            while True:
                try:
                    filas = agua_mes(a, m)
                    for row in filas:
                        w.writerow(row)
                    fh.flush()
                    ok += 1
                    print(f"[{i}/{total}] {a}-{m:02d}  ->  {len(filas)} provincias", flush=True)
                    break
                except Exception as e:
                    intento += 1
                    if intento >= 3:
                        print(f"[{i}/{total}] {a}-{m:02d}  ->  FALLO: {e}", flush=True)
                        break
                    time.sleep(3)
    print(f"\nLISTO: {ok}/{total} meses guardados en {DESTINO}")


if __name__ == "__main__":
    main()
