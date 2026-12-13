"""
unificar_tasa.py
================
Deja TODA la serie en una sola unidad: TASA de incidencia por 100 mil habitantes.

Entrada:
    data/processed/incidencia_dengue_semanal.csv  (serie limpia; unidad = CASOS o TASA)
    data/processed/poblacion_provincias.csv        (población por provincia, base MSP)

Qué hace:
    - Filas que ya están en TASA (2025 tardío y 2026): se dejan igual.
    - Filas en CASOS (2020-2024 y 2025 temprano): se convierten con
          tasa = casos / población × 100.000
      usando la MISMA población que usa el MSP (ver derivar_poblacion.py), así la
      serie entera queda comparable con las tasas oficiales.

Salida:
    data/processed/incidencia_dengue_tasa.csv
    columnas: anio, se, provincia, tasa_acum, tasa_nueva, origen, corregido, gap_semanas
      origen = 'tasa_MSP'           (venía medida como tasa)
             = 'convertida_de_casos' (casos ÷ población)

Uso:
    py -3 src/procesamiento/unificar_tasa.py
"""
import csv
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"


def cargar_poblacion():
    pob = {}
    p = PROC / "poblacion_provincias.csv"
    with p.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            pob[r["provincia"]] = float(r["poblacion"])
    return pob


def main():
    pob = cargar_poblacion()
    entrada = PROC / "incidencia_dengue_semanal.csv"
    salida = PROC / "incidencia_dengue_tasa.csv"

    filas, sin_pob = [], set()
    n_conv = n_tasa = 0
    with entrada.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            prov = r["provincia"]
            acum = float(r["acum_limpio"])
            nuevo = float(r["nuevo"])
            if r["unidad"] == "TASA":
                tasa_acum, tasa_nueva, origen = acum, nuevo, "tasa_MSP"
                n_tasa += 1
            else:  # CASOS -> convertir
                if prov not in pob:
                    sin_pob.add(prov)
                    continue
                factor = 100_000 / pob[prov]
                tasa_acum, tasa_nueva, origen = acum * factor, nuevo * factor, "convertida_de_casos"
                n_conv += 1
            filas.append({
                "anio": r["anio"], "se": int(r["se"]), "provincia": prov,
                "tasa_acum": round(tasa_acum, 2), "tasa_nueva": round(tasa_nueva, 2),
                "origen": origen, "corregido": r["corregido"], "gap_semanas": r["gap_semanas"],
            })

    filas.sort(key=lambda x: (x["anio"], x["provincia"], x["se"]))
    with salida.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_acum",
                                          "tasa_nueva", "origen", "corregido", "gap_semanas"])
        w.writeheader()
        w.writerows(filas)

    print("================ UNIFICACIÓN A TASA ================")
    print(f"Filas totales: {len(filas)}")
    print(f"  convertidas de casos (2020-2024, 2025 temprano): {n_conv}")
    print(f"  ya medidas como tasa (2025 tardío, 2026):        {n_tasa}")
    if sin_pob:
        print(f"  (aviso) sin población, se omitieron: {sorted(sin_pob)}")
    print(f"Guardado en: {salida.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
