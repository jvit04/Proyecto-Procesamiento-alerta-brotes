"""
descargar_gacetas.py
=====================
Descarga automáticamente las gacetas (boletines PDF) del Ministerio de Salud
Pública del Ecuador (MSP) para el proyecto de alerta temprana de brotes.

NO hay que adivinar los nombres de los archivos (cambian cada semana). En vez de
eso, el script abre la PÁGINA ÍNDICE de cada año, busca todos los enlaces que
terminan en .pdf y los descarga uno por uno.

Usa SOLO librerías estándar de Python (no hay que instalar nada).

Uso:
    py -3 src/ingesta/descargar_gacetas.py            # descarga todo
    py -3 src/ingesta/descargar_gacetas.py --dengue   # solo dengue
    py -3 src/ingesta/descargar_gacetas.py --lepto    # solo leptospirosis

Los PDFs quedan en:   data/raw/dengue/<año>/   y   data/raw/leptospirosis/<año>/
Y se genera un registro:   data/raw/manifiesto.csv  (qué se bajó y de dónde).
"""

import sys
import re
import csv
import time
import html
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit, quote
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError

# ---------------------------------------------------------------------------
# 1) FUENTES: por cada categoría, la lista de (año, página índice del MSP).
#    Si un enlace de año no existe todavía, el script lo salta sin romperse.
# ---------------------------------------------------------------------------
FUENTES = {
    "dengue": [
        ("2020", "https://www.salud.gob.ec/gacetas-vectoriales-2020/"),
        ("2021", "https://www.salud.gob.ec/gacetas-vectoriales-2021/"),
        ("2022", "https://www.salud.gob.ec/gacetas-vectoriales-2022/"),
        ("2023", "https://www.salud.gob.ec/gacetas-vectoriales-2023/"),
        ("2024", "https://www.salud.gob.ec/gacetas-vectoriales-2024/"),
        ("2025", "https://www.salud.gob.ec/gacetas-vectoriales-2025/"),
        ("2026", "https://www.salud.gob.ec/gacetas-vectoriales-2026/"),
        # Página general (enlaza a varios años, por si algún año suelto no tiene su propia página):
        ("otros", "https://www.salud.gob.ec/gacetas-vectoriales/"),
        ("2014-2017", "https://www.salud.gob.ec/gacetas-vectoriales-2014-2015-2016-2017/"),
    ],
    # La leptospirosis sale en las gacetas de "Enfermedades Zoonóticas" (Eventos_Zoo_DNVE).
    # El MSP cambió el nombre de las páginas índice entre años, así que para cada año
    # probamos los dos patrones conocidos; el que no exista se salta solo.
    "leptospirosis": [
        ("2020", "https://www.salud.gob.ec/enfermedades-zoonoticas-2020/"),
        ("2020", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2020/"),
        ("2021", "https://www.salud.gob.ec/enfermedades-zoonoticas-2021/"),
        ("2021", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2021/"),
        ("2022", "https://www.salud.gob.ec/enfermedades-zoonoticas-2022/"),
        ("2022", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2022/"),
        ("2023", "https://www.salud.gob.ec/enfermedades-zoonoticas-2023/"),
        ("2023", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2023/"),
        ("2024", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2024/"),
        ("2025", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2025/"),
        ("2026", "https://www.salud.gob.ec/gacetas-enfermedades-zoonoticas-2026/"),
        ("otros", "https://www.salud.gob.ec/enfermedades-zoonoticas/"),
    ],
}

# Carpeta base del proyecto (dos niveles arriba de este archivo: src/ingesta/ -> raíz)
RAIZ = Path(__file__).resolve().parents[2]
DESTINO_BASE = RAIZ / "data" / "raw"

# Nos presentamos como un navegador normal: algunos sitios del gobierno
# rechazan a los clientes que no ponen un "User-Agent".
CABECERAS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
}


def url_segura(url):
    """Convierte a %XX los caracteres no-ASCII de la URL (p. ej. la 'Ó' de ZOONÓTICAS).
    Sin esto, urlopen revienta con UnicodeEncodeError en nombres con tildes."""
    p = urlsplit(url)
    return urlunsplit((p.scheme, p.netloc, quote(p.path), quote(p.query, safe="=&"), ""))


def abrir(url, timeout=60):
    """Abre una URL devolviendo la respuesta (verificación SSL normal, activada)."""
    req = Request(url_segura(url), headers=CABECERAS)
    return urlopen(req, timeout=timeout)


def obtener_html(url):
    """Descarga una página y devuelve su HTML como texto."""
    with abrir(url) as r:
        datos = r.read()
    return datos.decode("utf-8", "ignore")


def extraer_links_pdf(html_texto, url_base):
    """Encuentra todos los enlaces .pdf dentro del HTML y los vuelve absolutos."""
    # Busca href="algo.pdf" (con comillas simples o dobles)
    crudos = re.findall(r'href=["\']([^"\']+?\.pdf)["\']', html_texto, flags=re.IGNORECASE)
    links = []
    vistos = set()
    for h in crudos:
        absoluto = urljoin(url_base, html.unescape(h))
        if "salud.gob.ec" in absoluto and absoluto not in vistos:
            vistos.add(absoluto)
            links.append(absoluto)
    return links


def semana_desde_nombre(nombre):
    """Intenta leer el número de semana epidemiológica (SE) del nombre del archivo."""
    m = re.search(r'SE[\s._-]*0*(\d{1,2})', nombre, flags=re.IGNORECASE)
    if m:
        return f"SE{int(m.group(1)):02d}"
    m = re.search(r'Gaceta[\s._-]*0*(\d{1,2})', nombre, flags=re.IGNORECASE)
    if m:
        return f"SE{int(m.group(1)):02d}"
    return "SE-desconocida"


def descargar_pdf(url, carpeta):
    """Descarga un PDF a 'carpeta'. Si ya existe, no lo vuelve a bajar."""
    nombre = url.split("/")[-1]
    destino = carpeta / nombre
    if destino.exists() and destino.stat().st_size > 0:
        return destino, "ya_existe"
    try:
        with abrir(url) as r:
            contenido = r.read()
        # Verificación simple de que sí es un PDF
        if not contenido[:4] == b"%PDF":
            return destino, "no_es_pdf"
        destino.write_bytes(contenido)
        return destino, "descargado"
    except Exception as e:                 # una URL mala no debe cortar toda la descarga
        return destino, f"error:{type(e).__name__}"


def procesar_categoria(categoria, registro):
    print(f"\n==================== {categoria.upper()} ====================")
    for anio, url in FUENTES[categoria]:
        carpeta = DESTINO_BASE / categoria / anio
        carpeta.mkdir(parents=True, exist_ok=True)

        # Si la fuente ya es un PDF directo (caso leptospirosis), se baja tal cual.
        if url.lower().endswith(".pdf"):
            pdfs = [url]
        else:
            # Si es una página índice, extraemos de ella todos los PDFs.
            print(f"\n[índice {anio}] {url}")
            try:
                html_texto = obtener_html(url)
            except (URLError, HTTPError) as e:
                print(f"   (!) No se pudo abrir la página ({e}). Se salta.")
                continue
            pdfs = extraer_links_pdf(html_texto, url)
            print(f"   Encontrados {len(pdfs)} PDFs.")

        for pdf_url in pdfs:
            destino, estado = descargar_pdf(pdf_url, carpeta)
            se = semana_desde_nombre(destino.name)
            marca = {"descargado": "OK ", "ya_existe": "== ", "no_es_pdf": "?? "}.get(estado, "XX ")
            print(f"   {marca}{se:16} {destino.name}")
            registro.append({
                "categoria": categoria, "anio": anio, "semana": se,
                "archivo": str(destino.relative_to(RAIZ)), "url": pdf_url, "estado": estado,
            })
            time.sleep(0.4)  # pausa breve para no saturar el servidor


def main():
    args = set(sys.argv[1:])
    if "--dengue" in args:
        categorias = ["dengue"]
    elif "--lepto" in args:
        categorias = ["leptospirosis"]
    else:
        categorias = ["dengue", "leptospirosis"]

    registro = []
    for cat in categorias:
        procesar_categoria(cat, registro)

    # Guardamos el manifiesto: documenta QUÉ se descargó y DE DÓNDE
    # (sirve para la "fecha de corte" que pide el proyecto y para la trazabilidad).
    manifiesto = DESTINO_BASE / "manifiesto.csv"
    with manifiesto.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["categoria", "anio", "semana", "archivo", "url", "estado"])
        w.writeheader()
        w.writerows(registro)

    total = len([r for r in registro if r["estado"] in ("descargado", "ya_existe")])
    print("\n----------------------------------------------")
    print(f"Listo. PDFs disponibles: {total}")
    print(f"Registro escrito en: {manifiesto.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
