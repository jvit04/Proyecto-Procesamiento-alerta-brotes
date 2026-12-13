"""
derivar_poblacion.py
====================
Obtiene la POBLACIÓN por provincia que usa el MSP (que es la proyección del INEC).

¿De dónde sale, sin descargar nada? Las gacetas de 2026 (ETV_Gaceta_31 a 48) publican
en la MISMA fila, por provincia, los CASOS acumulados y la TASA de incidencia. Como

        tasa = casos / población × 100.000      ->      población = casos / tasa × 100.000

se puede DESPEJAR la población exacta. Se hace sobre todas esas gacetas y se toma la
MEDIANA por provincia (así un PDF mal leído no mueve el resultado). La cifra es la misma
en todas las gacetas (varía <0,02%), lo que confirma que es el denominador real del MSP.

Ventaja: las tasas que calculemos para 2020-2024 quedan en la MISMA base que las tasas
oficiales de 2025-2026, de modo que toda la serie es comparable.

Salida:
    data/processed/poblacion_provincias.csv   (provincia, poblacion, n_gacetas, cv_pct)

Uso:
    py -3 src/ingesta/derivar_poblacion.py
"""
import csv
import re
import statistics
from pathlib import Path
from collections import defaultdict

import pdfplumber

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
from extraer_casos import normalizar, identificar_provincia

RAIZ = Path(__file__).resolve().parents[2]
CRUDO = RAIZ / "data" / "raw" / "dengue" / "2026"
PROC = RAIZ / "data" / "processed"

# Censo 2022 (conteo real) para cruzar; fuente INEC/censoecuador. Solo referencia.
CENSO_2022_NACIONAL = 16_938_986


def poblacion_de_gaceta(path):
    """Devuelve {provincia: poblacion} despejada de una gaceta combinada de 2026."""
    out = {}
    with pdfplumber.open(path) as pdf:
        for pg in pdf.pages:
            lineas = (pg.extract_text() or "").splitlines()
            es_dengue = any("DENGUE" in normalizar(l) and "INCIDENCIA" in normalizar(l)
                            for l in lineas)
            if not es_dengue:
                continue
            for ln in lineas:
                nombre = re.split(r"\s+\d", ln, maxsplit=1)[0].replace(".", "").strip()
                prov = identificar_provincia(nombre)
                if not prov:
                    continue
                tasas = re.findall(r"\d{1,3}(?:\.\d{3})*,\d+", ln)
                if not tasas:
                    continue
                tasa = float(tasas[-1].replace(".", "").replace(",", "."))
                # casos Total = último entero puro que aparece DESPUÉS de la última tasa
                resto = ln[ln.rfind(tasas[-1]) + len(tasas[-1]):]
                enteros = re.findall(r"\d{1,3}(?:\.\d{3})*(?!,)", resto)
                if not enteros or tasa <= 0:
                    continue
                casos = int(enteros[-1].replace(".", ""))
                if prov not in out:
                    out[prov] = casos / tasa * 100_000
            if out:
                return out   # primera página de dengue con datos
    return out


def main():
    # Gacetas combinadas (traen casos Y tasa): las tardías ETV_Gaceta_30..48
    archivos = sorted(CRUDO.glob("ETV_Gaceta_*.pdf"))
    muestras = defaultdict(list)
    usadas = 0
    for f in archivos:
        pob = poblacion_de_gaceta(f)
        # una gaceta sirve solo si trae casos para la mayoría de provincias
        if len(pob) >= 20:
            usadas += 1
            for p, v in pob.items():
                muestras[p].append(v)

    filas = []
    for prov, vals in muestras.items():
        med = statistics.median(vals)
        cv = (statistics.pstdev(vals) / med * 100) if len(vals) > 1 and med else 0.0
        filas.append((prov, round(med), len(vals), round(cv, 3)))
    filas.sort(key=lambda r: -r[1])

    out = PROC / "poblacion_provincias.csv"
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["provincia", "poblacion", "n_gacetas", "cv_pct"])
        w.writerows(filas)

    total = sum(r[1] for r in filas)
    print("================ POBLACIÓN (derivada del MSP/INEC) ================")
    print(f"Gacetas combinadas usadas: {usadas}")
    print(f"Provincias: {len(filas)}")
    print(f"{'PROVINCIA':24} {'POBLACION':>12} {'n':>3} {'cv%':>6}")
    for prov, pob, n, cv in filas:
        print(f"  {prov:24} {pob:12,} {n:3} {cv:6.3f}")
    print(f"\nTOTAL nacional (base MSP/proyección): {total:,}")
    print(f"Censo 2022 (conteo real):            {CENSO_2022_NACIONAL:,}")
    print(f"Relación: {100*total/CENSO_2022_NACIONAL:.1f}%  "
          f"(el MSP usa proyección, por eso es algo mayor que el censo)")
    print(f"\nGuardado en: {out.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
