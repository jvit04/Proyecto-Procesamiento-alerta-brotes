"""
extraer_casos.py
================
Lee las gacetas PDF de dengue (en data/raw/dengue/) y extrae la TABLA de casos
por provincia que trae cada boletín. De cada gaceta sacamos el total ACUMULADO
de casos por provincia hasta esa semana epidemiológica (SE).

Después, en otro paso, al restar semanas consecutivas obtendremos los casos
NUEVOS de cada semana (la serie que necesita el modelo).

Técnica: pdfplumber (una de las herramientas que nombra el proyecto). En vez de
confiar en "extract_tables" (que mezcla filas), usamos las POSICIONES de cada
palabra para reconstruir las filas por su coordenada vertical.

Uso:
    py -3 src/ingesta/extraer_casos.py

Salida:
    data/processed/casos_dengue_acumulado.csv   (2020-2024: anio, se, provincia, casos_acum, archivo)
    data/processed/tasas_dengue_acumulado.csv   (2025-2026: anio, se, provincia, tasa_acum, archivo)
    data/processed/cobertura_extraccion.csv      (qué PDFs funcionaron y cuáles no)

Nota: desde 2025 el MSP cambió el formato y ya no publica CASOS por provincia,
sino la TASA de incidencia (casos por cada 100 mil hab.). Por eso hay dos
archivos; más adelante se unifican todos a tasa usando la población del INEC.
"""

import re
import csv
import unicodedata
from pathlib import Path

import pdfplumber

RAIZ = Path(__file__).resolve().parents[2]
ENTRADA = RAIZ / "data" / "raw" / "dengue"
SALIDA = RAIZ / "data" / "processed"
SALIDA.mkdir(parents=True, exist_ok=True)

# Las 24 provincias del Ecuador (forma canónica, sin tildes y en mayúscula)
PROVINCIAS = [
    "AZUAY", "BOLIVAR", "CANAR", "CARCHI", "CHIMBORAZO", "COTOPAXI",
    "EL ORO", "ESMERALDAS", "GALAPAGOS", "GUAYAS", "IMBABURA", "LOJA",
    "LOS RIOS", "MANABI", "MORONA SANTIAGO", "NAPO", "ORELLANA", "PASTAZA",
    "PICHINCHA", "SANTA ELENA", "SANTO DOMINGO DE LOS TSACHILAS",
    "SUCUMBIOS", "TUNGURAHUA", "ZAMORA CHINCHIPE",
]


def normalizar(texto):
    """Quita tildes, pasa a mayúsculas y colapsa espacios."""
    if not texto:
        return ""
    t = unicodedata.normalize("NFD", texto)
    t = "".join(c for c in t if unicodedata.category(c) != "Mn")  # quita tildes
    t = t.upper().replace("Ñ", "N")
    t = re.sub(r"\s+", " ", t).strip()
    return t


def identificar_provincia(inicio_fila):
    """Dado el inicio de una fila, devuelve la provincia canónica (o None)."""
    n = normalizar(inicio_fila)
    for prov in PROVINCIAS:
        # coincide si uno es prefijo del otro (maneja nombres cortados como "SANTO DOMI..")
        clave = prov[:10]
        if n.startswith(clave) or prov.startswith(n[:10]):
            return prov
    return None


def enteros_de(tokens):
    """Devuelve los números ENTEROS de una lista de textos (ignora tasas con coma)."""
    valores = []
    for tok in tokens:
        # entero puro o con punto de miles: 84, 2.848, 48.422  (NO 2.295,72 que es tasa)
        if re.fullmatch(r"\d{1,3}(\.\d{3})+", tok):      # 2.848
            valores.append(int(tok.replace(".", "")))
        elif re.fullmatch(r"\d+", tok):                   # 84, 97
            valores.append(int(tok))
    return valores


def semana_del_contenido(texto_pagina1, nombre_archivo):
    """Deduce la semana epidemiológica (SE) de corte de la gaceta.

    Orden de confianza:
    1) Del NOMBRE del archivo junto a una palabra clave (SE, SEM, SEMANA, GACETA),
       p. ej. 'SE-24', 'SEM-33', 'Gaceta_45'. Es lo más fiable.
    2) Un número suelto de 1-2 cifras en el nombre (p. ej. '17.pdf').
    3) Último recurso: el rango 'SE 01-24' dentro del contenido.
    Solo se aceptan semanas válidas (1 a 53); así se descartan años (2025)
    y numeraciones raras (SE-102, SE-131).
    """
    base = re.sub(r"\.pdf$", "", nombre_archivo, flags=re.IGNORECASE)
    # 1) palabra clave + número (SEMANA/SEM/SE/GACETA)
    nums = [int(x) for x in re.findall(
        r"(?:SEMANA|SEM|SE|GACETA)[\s._-]*0*(\d{1,3})", base, re.IGNORECASE)]
    nums = [n for n in nums if 1 <= n <= 53]
    if nums:
        return max(nums)
    # 2) número suelto (no pegado a otros dígitos -> ignora años de 4 cifras)
    sueltos = [int(x) for x in re.findall(r"(?<!\d)(\d{1,2})(?!\d)", base)]
    sueltos = [n for n in sueltos if 1 <= n <= 53]
    if sueltos:
        return max(sueltos)
    # 3) respaldo: rango de corte "SE 01-24" en el contenido -> el número mayor
    t = normalizar(texto_pagina1)
    m = re.search(r"SE\s*0*\d{1,2}\s*-\s*0*(\d{1,2})", t)
    if m:
        v = int(m.group(1))
        if 1 <= v <= 53:
            return v
    return None


def tabla_provincias_dengue(pdf, textos):
    """Busca la página de la tabla de dengue por provincia y devuelve sus filas.

    Puede haber varias páginas con tablas por provincia (dengue, leishmaniasis,
    malaria...). Elegimos la que tiene una tabla con datos (>=10 provincias con
    al menos 2 números) y que habla MÁS de dengue que de otras enfermedades.
    'textos' es el texto ya extraído de cada página (para no releerlo).
    """
    candidatas = []
    for pagina, txt_crudo in zip(pdf.pages, textos):
        txt = normalizar(txt_crudo)
        if "DENGUE" in txt and "PROVINCIA" in txt:
            filas = reconstruir_filas(pagina)
            validas = [f for f in filas
                       if identificar_provincia(f["inicio"]) and len(enteros_de(f["tokens"])) >= 2]
            if len(validas) >= 10:
                # ¿qué tan "de dengue" es esta página? (vs leishmaniasis/malaria/chagas)
                otras = max(txt.count("LEISHMAN"), txt.count("MALARIA"), txt.count("CHAGAS"))
                score = txt.count("DENGUE") - otras
                candidatas.append((score, len(validas), filas))
    if not candidatas:
        return []
    candidatas.sort(key=lambda c: (c[0], c[1]), reverse=True)
    return candidatas[0][2]


def reconstruir_filas(pagina, tolerancia=3):
    """Agrupa las palabras de la página en filas según su coordenada vertical."""
    palabras = pagina.extract_words(use_text_flow=False, keep_blank_chars=False)
    filas = {}
    for w in palabras:
        clave = round(w["top"] / tolerancia)
        filas.setdefault(clave, []).append(w)
    resultado = []
    for clave in sorted(filas):
        ws = sorted(filas[clave], key=lambda w: w["x0"])
        textos = [w["text"] for w in ws]
        resultado.append({"inicio": " ".join(textos[:3]), "tokens": textos})
    return resultado


def tasa_a_float(texto):
    """Convierte una tasa escrita a la europea a número: '1.768,8' -> 1768.8 ; '14,1' -> 14.1"""
    return float(texto.replace(".", "").replace(",", "."))


def tabla_tasas_dengue(textos):
    """Formato NUEVO (2025-2026): la gaceta ya no da casos por provincia, sino la
    TASA de incidencia por 100 mil hab., con una columna 'Total' (acumulado).

    Se lee por LÍNEAS de texto (más robusto que por coordenadas):
    - La página correcta tiene una línea con TASA + DENGUE + PROVINCIA.
    - La tabla empieza tras el encabezado que arranca con 'PROVINCIA SE ...'.
    - El nombre de la provincia es lo que va ANTES del primer número de la fila
      (así se reconocen nombres cortados como 'MORONA SA..' o 'ZAMORA CHI..').
    - La ÚLTIMA tasa de la fila es la columna 'Total' (acumulado).
    Devuelve {provincia: tasa_total}.
    'textos' es el texto ya extraído de cada página.
    """
    for texto in textos:
        lineas = texto.splitlines()
        # La página debe ser la de DENGUE (título con incidencia/tasa de dengue).
        # Así se excluyen malaria, chagas, leishmaniasis, que tienen tablas iguales.
        es_dengue = any(
            ("DENGUE" in normalizar(ln) and "PROVINCIA" in normalizar(ln)) or
            ("DENGUE" in normalizar(ln) and "INCIDENCIA" in normalizar(ln))
            for ln in lineas
        )
        if not es_dengue:
            continue

        # Cualquier fila que empiece con provincia y tenga tasas (números con coma).
        # La ÚLTIMA tasa de la fila es el Total acumulado (el casos-Total, si lo hay,
        # es entero sin coma y no se captura). Me quedo con la 1a aparición (la tabla).
        por_prov = {}
        for ln in lineas:
            nombre = re.split(r"\s+\d", ln, maxsplit=1)[0].replace(".", "").strip()
            prov = identificar_provincia(nombre)
            if not prov:
                continue
            tasas = re.findall(r"\d{1,3}(?:\.\d{3})*,\d+", ln)
            if not tasas:
                continue
            if prov not in por_prov:
                por_prov[prov] = tasa_a_float(tasas[-1])
        if len(por_prov) >= 12:
            return por_prov
    return {}


def enteros_de_linea(linea):
    """Enteros de una línea EN ORDEN (punto = miles). Un token no-entero (texto o
    número con coma = tasa/porcentaje) mete None, que corta la secuencia de suma
    para no mezclar números de otras provincias que el mapa pega en la misma línea."""
    out = []
    for tok in linea.replace(",", " , ").split():
        if re.fullmatch(r"\d{1,3}(?:\.\d{3})+", tok):
            out.append(int(tok.replace(".", "")))
        elif re.fullmatch(r"\d+", tok):
            out.append(int(tok))
        else:
            out.append(None)
    return out


def total_por_suma(nums):
    """En un ACUMULADO, Total = acumulado_previo + casos_de_la_semana, o sea la suma
    de las columnas anteriores. Devuelve el PRIMER número que iguala la suma de los
    que lo preceden (la secuencia se reinicia en cada None). Así se toma el Total real
    y se ignora la contaminación del mapa que viene después en la misma línea."""
    seq = []
    for x in nums:
        if x is None:
            seq = []
            continue
        if len(seq) >= 2 and x == sum(seq):
            return x
        seq.append(x)
    return None


def tabla_casos_dengue(textos):
    """Formato de CASOS (2020-2024 y 2025 temprano): tabla 'Número de casos confirmados
    de Dengue por provincia'. Se lee por LÍNEAS y el Total se detecta con la regla de
    la suma (total_por_suma), que es robusta a la contaminación del mapa.
    Devuelve {provincia: total}."""
    for texto in textos:
        lineas = texto.splitlines()
        es_dengue = any(
            ("DENGUE" in normalizar(l) and "PROVINCIA" in normalizar(l)
             and ("CASOS" in normalizar(l) or "NUMERO" in normalizar(l)))
            for l in lineas
        )
        if not es_dengue:
            continue
        por_prov = {}
        for ln in lineas:
            nombre = re.split(r"\s+\d", ln, maxsplit=1)[0]
            prov = identificar_provincia(nombre)
            if not prov:
                continue
            total = total_por_suma(enteros_de_linea(ln))
            if total is not None and prov not in por_prov:
                por_prov[prov] = total
        if len(por_prov) >= 10:
            return por_prov
    return {}


def main():
    pdfs = sorted(ENTRADA.glob("*/*.pdf"))
    reg_casos = []   # formato viejo (2020-2024): CASOS absolutos
    reg_tasas = []   # formato nuevo (2025-2026): TASA por 100 mil hab.
    cobertura = []
    print(f"Procesando {len(pdfs)} PDFs de dengue...\n")

    for i, p in enumerate(pdfs, 1):
        anio = p.parent.name
        print(f"  [{i:3}/{len(pdfs)}] {anio}/{p.name}", flush=True)
        try:
            with pdfplumber.open(p) as pdf:
                textos = [(pg.extract_text() or "") for pg in pdf.pages]  # leer 1 sola vez
                se = semana_del_contenido(textos[0] if textos else "", p.name)
                # OJO: tasas PRIMERO. El formato nuevo (2025+) da tasas; si se
                # buscaran casos primero, el detector viejo agarra fragmentos de
                # la tabla de tasas como si fueran enteros -> números basura.
                # El MSP cambió el formato en 2025: hasta 2024 publica CASOS por
                # provincia; desde 2025 publica TASAS (2025 temprano aún trae casos,
                # por eso ahí tasas tiene prioridad y casos respalda).
                if anio <= "2024":
                    tasas = {}
                    casos = tabla_casos_dengue(textos)
                else:
                    tasas = tabla_tasas_dengue(textos)
                    casos = {} if tasas else tabla_casos_dengue(textos)
                filas = [] if (tasas or casos) else tabla_provincias_dengue(pdf, textos)  # respaldo coordenadas
        except Exception as e:
            cobertura.append({"archivo": p.name, "anio": anio, "se": "", "provincias": 0, "estado": f"error:{e}"})
            continue

        if tasas:
            # ---- formato nuevo (2025+): tabla de TASAS por 100 mil hab. ----
            for prov, total in tasas.items():
                reg_tasas.append({"anio": anio, "se": se, "provincia": prov,
                                  "tasa_acum": total, "archivo": p.name})
            cobertura.append({"archivo": p.name, "anio": anio, "se": se or "", "provincias": len(tasas),
                              "estado": "ok_tasa"})
        elif casos:
            # ---- CASOS por líneas (regla de la suma, preciso) ----
            for prov, total in casos.items():
                reg_casos.append({"anio": anio, "se": se, "provincia": prov,
                                  "casos_acum": int(total), "archivo": p.name})
            cobertura.append({"archivo": p.name, "anio": anio, "se": se or "", "provincias": len(casos),
                              "estado": "ok" if len(casos) >= 10 else "pocas_provincias"})
        elif filas:
            # ---- respaldo: CASOS por coordenadas (menos fiable, usa max) ----
            por_prov = {}
            for fila in filas:
                prov = identificar_provincia(fila["inicio"])
                if not prov:
                    continue
                enteros = enteros_de(fila["tokens"])
                if len(enteros) < 2:   # filas del mapa traen un solo número -> se descartan
                    continue
                total = max(enteros)   # el acumulado total es SIEMPRE el número mayor
                if prov not in por_prov or total > por_prov[prov]:
                    por_prov[prov] = total
            for prov, total in por_prov.items():
                reg_casos.append({"anio": anio, "se": se, "provincia": prov,
                                  "casos_acum": total, "archivo": p.name})
            n_prov = len(por_prov)
            cobertura.append({"archivo": p.name, "anio": anio, "se": se or "", "provincias": n_prov,
                              "estado": "ok_coord" if n_prov >= 10 else "pocas_provincias"})
        else:
            cobertura.append({"archivo": p.name, "anio": anio, "se": se or "", "provincias": 0,
                              "estado": "sin_tabla"})

    # Guardar CASOS (2020-2024)
    salida_casos = SALIDA / "casos_dengue_acumulado.csv"
    with salida_casos.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "casos_acum", "archivo"])
        w.writeheader()
        w.writerows(reg_casos)

    # Guardar TASAS (2025-2026)
    salida_tasas = SALIDA / "tasas_dengue_acumulado.csv"
    with salida_tasas.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_acum", "archivo"])
        w.writeheader()
        w.writerows(reg_tasas)

    salida_cob = SALIDA / "cobertura_extraccion.csv"
    with salida_cob.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["archivo", "anio", "se", "provincias", "estado"])
        w.writeheader()
        w.writerows(cobertura)

    # Resumen en pantalla
    print("================ RESUMEN ================")
    por_anio = {}
    for c in cobertura:
        d = por_anio.setdefault(c["anio"], {"casos": 0, "coord": 0, "tasa": 0, "total": 0})
        d["total"] += 1
        if c["estado"] == "ok":
            d["casos"] += 1
        elif c["estado"] == "ok_coord":
            d["coord"] += 1
        elif c["estado"] == "ok_tasa":
            d["tasa"] += 1
    print("   año   casos  coord  tasas  / total   (casos=líneas preciso, coord=respaldo)")
    for anio in sorted(por_anio):
        d = por_anio[anio]
        print(f"  {anio}:  {d['casos']:4}   {d['coord']:4}   {d['tasa']:4}  / {d['total']:4}")
    print(f"\nFilas CASOS (2020-2024): {len(reg_casos):5}  -> {salida_casos.relative_to(RAIZ)}")
    print(f"Filas TASAS (2025-2026): {len(reg_tasas):5}  -> {salida_tasas.relative_to(RAIZ)}")
    print(f"Cobertura:                     -> {salida_cob.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
