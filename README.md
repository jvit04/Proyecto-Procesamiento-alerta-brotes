<div align="center">
  <img src="dashboard/assets/branding/visio-icon.png" alt="Logotipo VISIO" width="110">
  <h1>VISIO</h1>
  <p><strong>Anticipar para proteger.</strong></p>
  <p>Sistema Big Data de alerta temprana de brotes epidemiológicos en Ecuador</p>
</div>

## Descripción

VISIO es un proyecto académico que integra datos epidemiológicos, ambientales y poblacionales para estimar el riesgo de brotes de dengue y leptospirosis por provincia y semana epidemiológica, con un horizonte de 2 a 4 semanas. Estudia datos del periodo 2020–2026 y contempla las 24 provincias de Ecuador, con cobertura variable según enfermedad y semana.

El sistema combina almacenamiento distribuido, procesamiento batch, reproducción histórica mediante streaming, aprendizaje automático y visualización interactiva. No constituye un sistema oficial de vigilancia sanitaria ni una herramienta de diagnóstico.

## Arquitectura

```mermaid
flowchart TD
    A[MSP · INEC · Open-Meteo · CHIRPS · Sentinel-1] --> B[Ingesta y preparación de datos]
    B --> C[Hadoop HDFS]
    C --> D[Spark Batch y features V3]
    D --> E[Entrenamiento Spark MLlib]
    E --> F[Modelos en HDFS]
    B --> G[Productores de eventos históricos]
    G --> H[Apache Kafka]
    H --> I[Spark Streaming V3]
    F --> I
    I --> J[Kafka: alertas]
    J --> K[Consumidor de alertas]
    K --> L[Dashboard técnico]
    M[Exportación de resultados predictivos] --> N[JSON de riesgo provincial]
    N --> O[App ciudadana]
    L -. Acceso .-> O
```

## Fuentes de datos

| Fuente | Información |
|---|---|
| Ministerio de Salud Pública (MSP) | Gacetas epidemiológicas de dengue y leptospirosis |
| INEC | Población provincial |
| Open-Meteo | Variables meteorológicas, como temperatura y humedad |
| CHIRPS | Precipitación |
| Sentinel-1 / Google Earth Engine | Información satelital de agua estancada |

Consultar `docs/fuentes/` para la documentación disponible sobre las fuentes.

## Tecnologías

| Tecnología | Función |
|---|---|
| Hadoop HDFS 3.2.1 | Almacenamiento distribuido |
| Apache Kafka 3.7.0 (KRaft) | Transporte de eventos |
| Apache Spark 3.5.1 | Procesamiento batch y streaming |
| Spark MLlib | Entrenamiento e inferencia |
| Python 3 | Ingesta, preparación, productores y consumidor |
| Docker Compose | Configuración de infraestructura |
| HTML, CSS y JavaScript | Dashboard y prototipo ciudadano |

## Modelos predictivos V3

El objetivo predictivo es identificar si se producirá al menos un brote en el horizonte de 2 a 4 semanas posteriores a la observación. Se utiliza una separación temporal: entrenamiento 2020–2023, validación 2024 y prueba 2025–2026.

Resultados de referencia del conjunto de prueba completo:

| Métrica | Dengue | Leptospirosis |
|---|---:|---:|
| Algoritmo | Gradient Boosted Trees | Random Forest |
| AUC-ROC | 0,7259 | 0,5128 |
| Recall | 81,44 % | 100 % |
| F1-Score | 65,38 % | 81,13 % |
| Umbral de clasificación | 0,65 | 0,05 |

El modelo de leptospirosis es experimental: con el umbral seleccionado clasifica todos los registros del conjunto de prueba completo como positivos. Su recall elevado no implica buena capacidad discriminativa. Los scores no deben interpretarse como probabilidades clínicas calibradas.

## Inicio rápido: visualizar las interfaces

Desde la raíz del repositorio, con Python 3 instalado:

```bash
python3 -m http.server 8000 --bind 127.0.0.1 --directory dashboard
```

En Windows puede utilizarse `python` en lugar de `python3`, según la instalación.

- Dashboard: http://127.0.0.1:8000/
- Aplicación ciudadana: http://127.0.0.1:8000/app-ciudadana/

Esta modalidad sirve los archivos disponibles en el repositorio; no ejecuta Kafka, Spark ni inferencia nueva. Las alertas de streaming generadas localmente no se incluyen en Git. Detener el servidor con Ctrl+C antes de iniciar el sistema completo.

## Ejecutar el sistema completo

### Requisitos

- Git, Bash, Python 3 con soporte para `venv`, y `curl`.
- Docker Engine o Docker Desktop con Docker Compose v2 y permisos para ejecutar Docker.
- Conexión a internet para descargar imágenes y dependencias en la primera preparación.
- Espacio en disco para imágenes, datos, modelos y volúmenes HDFS.
- Memoria suficiente para el host y los servicios. Los límites configurados suman 7 GB; se recomienda un equipo con 12 GB o más para mayor margen, sin que ello constituya un mínimo validado.

El procedimiento automatizado se ha utilizado en Fedora Linux. Una instalación completamente limpia en otro equipo y el flujo completo bajo Windows/WSL2 no han sido validados de extremo a extremo.

### Descargar e iniciar

```bash
git clone https://github.com/jvit04/Proyecto-Procesamiento-alerta-brotes.git
cd Proyecto-Procesamiento-alerta-brotes
bash docker/iniciar_visio.sh
```

El script crea el entorno virtual si es necesario, comprueba la dependencia Kafka, construye y arranca los contenedores, espera la infraestructura, prepara los tópicos, procesa datos y entrena modelos cuando faltan los resultados esperados en HDFS. Después exporta métricas y series e inicia el streaming, el consumidor y el servidor HTTP.

La primera preparación puede tardar varios minutos o más, según los recursos del equipo. Para preparar sin iniciar los procesos de aplicación:

```bash
bash docker/iniciar_visio.sh --preparar
```

### Demostración del streaming

Con el script de inicio activo y Spark Streaming listo, abrir otra terminal en la raíz del repositorio:

```bash
source .venv/bin/activate
python src/kafka/productor_clima_v3.py --desde 2025 --hasta 2025 --se-desde 14 --se-hasta 14 --intervalo 0
python src/kafka/productor_casos_v3.py --desde 2025 --hasta 2025 --se-desde 14 --se-hasta 14 --intervalo 0
```

Los comandos reproducen eventos históricos de la semana epidemiológica 14 de 2025; no son notificaciones sanitarias en tiempo real. En un entorno nuevo, pueden reproducirse primero semanas anteriores (por ejemplo, 1–13 de 2025) cambiando los argumentos de ambos productores. Esperar a que se procesen antes de publicar la siguiente semana. Los resultados dependen de la cobertura, los datos disponibles y el estado del streaming/checkpoints.

```bash
python -c "import json; d=json.load(open('dashboard/assets/alertas_live_v3.json')); print('Total de alertas:', len(d['alertas']))"
```

Ejecutar la comprobación cuando el consumidor haya generado el archivo. Para observar los servicios:

| Interfaz | Dirección |
|---|---|
| VISIO | http://localhost:8000 |
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Kafka (broker local) | localhost:29092 |

Consultar [la guía de infraestructura](docker/README.md) para registros, diagnóstico y apagado.

## Interfaces

### Dashboard técnico

Permite explorar riesgo provincial, ranking, canal endémico, factores ambientales, métricas predictivas y estado del sistema.

![Dashboard principal](docs/evidencias/10-dashboard/dashboard_principal.png)

![Métricas de los modelos](docs/evidencias/10-dashboard/metricas_modelo.png)

### VISIO Ciudadano

Prototipo web con interfaz móvil, accesible mediante «Mantenerse informado» desde el dashboard. Consume una exportación JSON de resultados predictivos por provincia y enfermedad, con respaldo integrado. No se ha confirmado la regeneración automática de ese JSON desde el streaming. Los reportes se almacenan localmente en el navegador y los estados de intervención sanitaria son simulados para la demostración.

## Estructura del repositorio

```text
data/
  processed/          Datos procesados originales
  processed_v2/       Datos procesados V2
  candidato_v3/       Datos candidatos V3
src/                  Ingesta, procesamiento, Spark y Kafka
  spark/              Batch, features, entrenamiento y streaming
  kafka/              Productores y consumidor
  procesamiento/      Preparación y auditoría de datos
docker/               Compose, imagen Spark y scripts de inicio
dashboard/            Dashboard, recursos y app ciudadana
docs/                 Fuentes, métricas y evidencias
requirements.txt      Dependencia Python del cliente Kafka
```

## Datos y reproducibilidad

Los CSV procesados y candidatos V3 están versionados. Las gacetas originales de `data/raw/`, los modelos generados localmente, los logs y las alertas de streaming se excluyen de Git. Los modelos V3 se preparan en HDFS mediante el script de inicio. Si existen gacetas locales, el script intenta incorporarlas a la zona `/raw` de HDFS.

La configuración de Docker Compose y las versiones de las imágenes facilitan la reproducción del entorno. Esto no equivale a garantizar resultados idénticos en cualquier plataforma ni una instalación limpia ya certificada.

## Limitaciones

- Cobertura epidemiológica y ambiental variable por provincia y semana.
- Capacidad discriminativa limitada del modelo de leptospirosis.
- Streaming basado en reproducción histórica, no en una fuente oficial de eventos en directo.
- Aplicación ciudadana experimental, sin integración institucional de reportes.
- Infraestructura académica de un solo nodo trabajador Spark y un DataNode; no diseñada para producción ni alta disponibilidad.

## Evidencias y contexto académico

Las evidencias se encuentran en `docs/evidencias/`, incluida la visualización de [agua estancada mediante Google Earth Engine](docs/evidencias/10-dashboard/agua_estancada_ee.png).

Proyecto académico de Procesamiento Masivo de Datos — Universidad de Especialidades Espíritu Santo (UEES).

Desarrollado por José Andrés Viteri Hoyos y Leonor.

**VISIO — Anticipar para proteger.**
