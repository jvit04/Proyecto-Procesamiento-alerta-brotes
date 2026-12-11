"""
extraer_leptospirosis.py
========================
Extrae los CASOS acumulados de LEPTOSPIROSIS por provincia desde las gacetas de
"Enfermedades Zoonóticas" del MSP (2020-2026).

La leptospirosis tiene pocos casos (decenas a pocos cientos al año) y el formato
cambió con los años, así que se usan DOS lecturas y se elige la mejor:
  - CUADRÍCULA (pdfplumber.extract_tables): para los años con tabla con líneas.
    El total de cada provincia es el número MAYOR de su fila (total = acum + nuevo),
    ignorando números >=1000 (que son el AÑO colado, no casos).
  - TEXTO por líneas: para los años sin cuadrícula. El total es el PRIMER número
    tras el nombre de la provincia (la tabla vieja es de una sola columna y el mapa
    mete basura DESPUÉS).
Se toma la lectura con más provincias (>=8). La validación real (que el acumulado
nacional crezca semana a semana) se hace aparte, al revisar la cobertura.

Salidas:
    data/processed/casos_leptospirosis_acumulado.csv  (anio, se, provincia, casos_acum, archivo)
    data/processed/cobertura_leptospirosis.csv

Uso:
    py -3 src/ingesta/extraer_leptospirosis.py
"""
import csv
import re
import sys
from pathlib import Path

import pdfplumber

sys.path.insert(0, str(Path(__file__).resolve().parent))
from extraer_casos import normalizar, identificar_provincia

RAIZ = Path(__file__).resolve().parents[2]
CRUDO = RAIZ / "data" / "raw" / "leptospirosis"
PROC = RAIZ / "data" / "processed"


def semana_lepto(nombre, texto):
    """SE de la gaceta. Muchas son acumuladas 'SE 01-26' -> interesa la ÚLTIMA (26)."""
    s = nombre + " " + normalizar(texto[:400])
    # rango acumulado 'SE 01-26' (SIEMPRE empieza en 01): tomar el FINAL (26).
    # Ojo: 'SE-34-1' NO es rango (el -1 es variante del archivo), por eso exijo que
    # el primer número sea 1.
    m = re.search(r"SE[\s._-]*0*1\s*[-_]\s*0*(\d{1,2})", s, re.IGNORECASE)
    if m and 1 < int(m.group(1)) <= 53:
        return int(m.group(1))
    ses = [int(n) for n in re.findall(r"SE[\s._-]*0*(\d{1,2})", s, re.IGNORECASE)]
    ses = [x for x in ses if 1 <= x <= 53]
    return max(ses) if ses else None


TOPE = 600   # ninguna provincia tiene tantos casos de leptospirosis en un año


def por_grid(pg):
    mejor = {}
    for t in pg.extract_tables():
        tmp = {}
        for row in t:
            prov = identificar_provincia(str(row[0] or ""))
            nums = [int(x) for cell in row for x in re.findall(r"\d+", str(cell or "")) if int(x) < TOPE]
            if prov and nums and prov not in tmp:
                tmp[prov] = max(nums)            # total = acum + nuevo = el mayor
        if len(tmp) > len(mejor):
            mejor = tmp
    return mejor


def por_texto(texto):
    tmp = {}
    for ln in texto.splitlines():
        m = re.match(r"(.+?)\s+(\d+)", ln)
        if not m:
            continue
        prov = identificar_provincia(m.group(1))
        if prov and prov not in tmp and int(m.group(2)) < TOPE:
            tmp[prov] = int(m.group(2))          # primer número tras el nombre
    return tmp


def totales_impresos(texto):
    """Números que aparecen tras la palabra 'Total' (el total nacional de casos)."""
    return {int(n) for n in re.findall(r"[Tt]otal\D{0,4}(\d{1,4})", texto) if int(n) < 2000}


def extraer(pdf):
    """Solo acepta la lectura (grid o texto) cuya SUMA de provincias CUADRE con el
    total nacional impreso en la gaceta (tolerancia 15%). Si ninguna cuadra, se
    descarta el archivo: mejor un hueco que un dato contaminado."""
    for pg in pdf.pages:
        texto = pg.extract_text() or ""
        if "LEPTOSPIR" not in normalizar(texto) or "PROVINCIA" not in normalizar(texto):
            continue
        impresos = totales_impresos(texto)
        if not impresos:
            continue
        mejor = None
        for res, via in [(por_grid(pg), "grid"), (por_texto(texto), "texto")]:
            if len(res) < 8:
                continue
            s = sum(res.values())
            if s > 1500:            # tope de realidad: el país nunca pasa de ~1500 casos/año
                continue
            if any(abs(s - t) <= max(5, 0.15 * t) for t in impresos):   # cuadra
                if mejor is None or len(res) > len(mejor[0]):
                    mejor = (res, via)
        if mejor:
            return mejor[0], mejor[1]
    return {}, "sin_tabla"


def main():
    pdfs = sorted(CRUDO.glob("*/*.pdf"))
    filas, cobertura = [], []
    for p in pdfs:
        anio = p.parent.name
        try:
            with pdfplumber.open(p) as pdf:
                prov_casos, via = extraer(pdf)
                texto0 = (pdf.pages[0].extract_text() or "") if pdf.pages else ""
            se = semana_lepto(p.name, texto0)
        except Exception as e:
            prov_casos, via, se = {}, f"error:{type(e).__name__}", None
        cobertura.append({"anio": anio, "archivo": p.name, "se": se or "",
                          "estado": via, "n_prov": len(prov_casos)})
        if prov_casos and se:
            for prov, casos in prov_casos.items():
                filas.append({"anio": anio, "se": se, "provincia": prov,
                              "casos_acum": casos, "archivo": p.name})
        print(f"  [{via:9}] {anio} SE{se}  {len(prov_casos):2} prov  {p.name[:34]}")

    with (PROC / "casos_leptospirosis_acumulado.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "casos_acum", "archivo"])
        w.writeheader()
        w.writerows(filas)
    with (PROC / "cobertura_leptospirosis.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "archivo", "se", "estado", "n_prov"])
        w.writeheader()
        w.writerows(cobertura)

    from collections import Counter
    c = Counter(r["estado"].split(":")[0] for r in cobertura)
    print("\n================ RESUMEN LEPTOSPIROSIS ================")
    print("estados:", dict(c))
    print(f"Filas: {len(filas)}  -> casos_leptospirosis_acumulado.csv")


if __name__ == "__main__":
    main()
