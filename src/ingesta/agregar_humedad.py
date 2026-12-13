"""
agregar_humedad.py
==================
Añade la HUMEDAD relativa media por provincia y semana al archivo de clima, sin tocar la
lluvia ni la temperatura que ya estaban. Open-Meteo entrega la humedad SOLO por hora, así
que se pide por hora (relative_humidity_2m) y se promedia por semana epidemiológica (ISO).

Es REANUDABLE: si ya hay humedad para una provincia, la salta.

Fuente: archive-api.open-meteo.com (ERA5, gratis, sin clave).

Salida (se reescribe sobre el mismo archivo, agregando la columna 'humedad'):
    data/processed/clima_provincias_semanal.csv
    columnas: anio, se, provincia, lluvia_mm, temp_media, dias, humedad

Uso:
    py -3 src/ingesta/agregar_humedad.py
"""
import csv
import json
import os
import sys
import time
import datetime as dt
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.parse import urlencode
from urllib.error import HTTPError
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))
from descargar_clima import COORDS, INICIO, FIN   # mismas coordenadas y periodo

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"
CLIMA = PROC / "clima_provincias_semanal.csv"
BASE = "https://archive-api.open-meteo.com/v1/archive"


def pedir_humedad(lat, lon):
    params = urlencode({
        "latitude": lat, "longitude": lon,
        "start_date": INICIO, "end_date": FIN,
        "hourly": "relative_humidity_2m",
        "timezone": "America/Guayaquil",
    })
    req = Request(f"{BASE}?{params}", headers={"User-Agent": "alerta-brotes/1.0"})
    for intento in range(6):
        try:
            with urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode("utf-8"))
        except HTTPError as e:
            if e.code == 429:
                print("    (429, espero 60s para no saturar...)", flush=True)
                time.sleep(60)
                continue
            raise
        except Exception:
            if intento == 5:
                raise
            time.sleep(5)
    raise RuntimeError("no se pudo tras varios reintentos")


def humedad_semanal(lat, lon):
    """Devuelve {(anio_iso, se): humedad_media} para una provincia."""
    datos = pedir_humedad(lat, lon)
    h = datos["hourly"]
    sem = defaultdict(list)
    for fecha, hum in zip(h["time"], h["relative_humidity_2m"]):
        if hum is None:
            continue
        iso = dt.date.fromisoformat(fecha[:10]).isocalendar()
        sem[(iso[0], iso[1])].append(hum)
    return {k: round(sum(v) / len(v), 1) for k, v in sem.items() if v}


def main():
    if not CLIMA.exists():
        print("No existe el clima base; corre primero descargar_clima.py")
        return

    # cargar el clima actual
    with CLIMA.open(encoding="utf-8") as f:
        filas = list(csv.DictReader(f))

    # provincias que YA tienen humedad (reanudable)
    hechas = {r["provincia"] for r in filas
              if r.get("humedad") not in (None, "", "nan")}
    if hechas:
        print(f"Reanudando: {len(hechas)} provincias ya tenían humedad.", flush=True)

    total = len(COORDS)
    for i, (prov, (lat, lon)) in enumerate(COORDS.items(), 1):
        if prov in hechas:
            print(f"[{i}/{total}] {prov:32} (ya estaba, se salta)", flush=True)
            continue
        hs = humedad_semanal(lat, lon)
        n = 0
        for r in filas:
            if r["provincia"] == prov:
                clave = (int(r["anio"]), int(r["se"]))
                if clave in hs:
                    r["humedad"] = hs[clave]
                    n += 1
        # reescribir tras cada provincia (por si se corta)
        with CLIMA.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia",
                                              "lluvia_mm", "temp_media", "dias", "humedad"])
            w.writeheader()
            for r in filas:
                r.setdefault("humedad", "")
                w.writerow(r)
        print(f"[{i}/{total}] {prov:32} {n} semanas con humedad  OK", flush=True)
        time.sleep(2)

    print(f"\n================ HUMEDAD AÑADIDA ================")
    print(f"Archivo: {CLIMA.relative_to(RAIZ)}  (columna 'humedad')")


if __name__ == "__main__":
    main()
