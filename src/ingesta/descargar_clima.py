"""
descargar_clima.py
==================
Baja el CLIMA (lluvia y temperatura) por provincia desde Open-Meteo (gratis, sin clave),
y lo agrega a SEMANA epidemiológica para cruzarlo con los datos de enfermedad.

¿Por qué el clima? El dengue (mosquito en agua estancada) y la leptospirosis (agua
contaminada tras inundaciones) suben unas semanas DESPUÉS de la lluvia y el calor. Por eso
el clima es la mejor "pista" para predecir brotes con anticipación.

Fuente: archive-api.open-meteo.com (datos históricos diarios). Se usa la coordenada de la
CAPITAL de cada provincia como representativa.

Para cada provincia pide:
    precipitation_sum       (mm de lluvia al día)
    temperature_2m_mean     (temperatura media del día, °C)
y los agrega por SEMANA ISO (año, semana): lluvia = suma de la semana, temp = promedio.

Salida:
    data/processed/clima_provincias_semanal.csv
    columnas: anio, se, provincia, lluvia_mm, temp_media, dias

Uso:
    py -3 src/ingesta/descargar_clima.py
"""
import csv
import json
import time
import datetime as dt
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.parse import urlencode
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"

INICIO = "2020-01-01"
FIN = "2026-12-01"   # el archivo histórico va con unos días de retraso

# Coordenadas de la capital de cada provincia (nombres EXACTOS como en los datos).
COORDS = {
    "GUAYAS": (-2.19, -79.88),
    "PICHINCHA": (-0.18, -78.47),
    "MANABI": (-1.05, -80.45),
    "LOS RIOS": (-1.80, -79.53),
    "AZUAY": (-2.90, -79.00),
    "EL ORO": (-3.26, -79.96),
    "ESMERALDAS": (0.97, -79.65),
    "TUNGURAHUA": (-1.24, -78.62),
    "SANTO DOMINGO DE LOS TSACHILAS": (-0.25, -79.17),
    "IMBABURA": (0.35, -78.12),
    "LOJA": (-3.99, -79.20),
    "COTOPAXI": (-0.93, -78.62),
    "CHIMBORAZO": (-1.66, -78.65),
    "SANTA ELENA": (-2.23, -80.86),
    "CANAR": (-2.74, -78.85),
    "MORONA SANTIAGO": (-2.31, -78.12),
    "BOLIVAR": (-1.59, -79.00),
    "SUCUMBIOS": (0.09, -76.88),
    "ORELLANA": (-0.46, -76.98),
    "CARCHI": (0.81, -77.72),
    "NAPO": (-0.99, -77.81),
    "PASTAZA": (-1.49, -78.00),
    "ZAMORA CHINCHIPE": (-4.07, -78.95),
    "GALAPAGOS": (-0.90, -89.61),
}

BASE = "https://archive-api.open-meteo.com/v1/archive"


def pedir(lat, lon):
    params = urlencode({
        "latitude": lat, "longitude": lon,
        "start_date": INICIO, "end_date": FIN,
        "daily": "precipitation_sum,temperature_2m_mean",
        "timezone": "America/Guayaquil",
    })
    req = Request(f"{BASE}?{params}", headers={"User-Agent": "alerta-brotes/1.0"})
    from urllib.error import HTTPError
    for intento in range(6):
        try:
            with urlopen(req, timeout=60) as r:
                return json.loads(r.read().decode("utf-8"))
        except HTTPError as e:
            if e.code == 429:            # límite por minuto: esperar y reintentar
                espera = 60
                print(f"    (429, espero {espera}s para no saturar el servidor...)")
                time.sleep(espera)
                continue
            raise
        except Exception:
            if intento == 5:
                raise
            time.sleep(5)
    raise RuntimeError("no se pudo tras varios reintentos")


def leer_existente(salida):
    """Para RETOMAR: devuelve (filas_previas, provincias_ya_hechas)."""
    if not salida.exists():
        return [], set()
    filas, hechas = [], set()
    with salida.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            filas.append(r)
            hechas.add(r["provincia"])
    return filas, hechas


def guardar(salida, filas):
    filas = sorted(filas, key=lambda r: (r["anio"], r["provincia"], int(r["se"])))
    with salida.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "lluvia_mm", "temp_media", "dias"])
        w.writeheader()
        w.writerows(filas)


def main():
    salida = PROC / "clima_provincias_semanal.csv"
    filas, hechas = leer_existente(salida)   # RETOMAR lo ya descargado
    if hechas:
        print(f"Retomando: ya estaban {len(hechas)} provincias.")

    for prov, (lat, lon) in COORDS.items():
        if prov in hechas:
            print(f"  {prov:32} (ya estaba, se salta)")
            continue
        datos = pedir(lat, lon)
        d = datos["daily"]
        sem = defaultdict(lambda: {"lluvia": 0.0, "temps": []})
        for fecha, lluvia, temp in zip(d["time"], d["precipitation_sum"], d["temperature_2m_mean"]):
            iso = dt.date.fromisoformat(fecha).isocalendar()
            clave = (iso[0], iso[1])   # (año ISO, semana ISO)
            if lluvia is not None:
                sem[clave]["lluvia"] += lluvia
            if temp is not None:
                sem[clave]["temps"].append(temp)
        for (anio, se), v in sem.items():
            if not v["temps"]:
                continue
            filas.append({
                "anio": str(anio), "se": se, "provincia": prov,
                "lluvia_mm": round(v["lluvia"], 1),
                "temp_media": round(sum(v["temps"]) / len(v["temps"]), 1),
                "dias": len(v["temps"]),
            })
        guardar(salida, filas)          # guardar tras cada provincia (por si se corta)
        print(f"  {prov:32} {len(d['time'])} días  OK")
        time.sleep(2)                   # más pausa para no toparse con el límite

    print(f"\n================ CLIMA ================")
    print(f"Filas (provincia-semana): {len(filas)}")
    print(f"Provincias: {len(COORDS)}   Periodo: {INICIO} a {FIN}")
    print(f"Guardado en: {salida.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
