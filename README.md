<div align="center">

# osu! Coach

### Replay analytics · Data engineering · Machine learning

**v0.1 — Data Engine**

Del movimiento de un jugador a datos estructurados, experimentos reproducibles y predicciones del cursor.

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Spark 3.5.7](https://img.shields.io/badge/Apache%20Spark-3.5.7-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Java 11](https://img.shields.io/badge/Java-11-ED8B00?style=flat-square)
![Apache Parquet](https://img.shields.io/badge/Storage-Parquet-56B3D6?style=flat-square)
![Data Engine v0.1](https://img.shields.io/badge/Version-v0.1-FF66AA?style=flat-square)

[Arquitectura](#arquitectura) · [Resultados](#resultados) · [Comenzar](#comenzar) · [Documentación](#documentación) · [Roadmap](#roadmap)

</div>

---

## ¿Qué es osu! Coach?

**osu! Coach** es un proyecto de análisis de telemetría de [osu!](https://osu.ppy.sh/), un juego de ritmo en el que la coordinación entre el cursor y las pulsaciones es fundamental. Cada replay registra una secuencia de posiciones, tiempos y teclas que puede revelar cómo se mueve un jugador a lo largo de una partida.

La visión del proyecto es transformar esos registros en información útil para estudiar el desempeño y, en el futuro, generar perfiles de habilidad y recomendaciones de entrenamiento.

La primera versión se centra en los cimientos: **un motor de datos por lotes, trazable y reproducible**, construido con Apache Spark. Convierte replays binarios en tablas analíticas y demuestra su utilidad mediante un experimento de predicción del movimiento del cursor a 32 ms.

> [!NOTE]
> La versión actual no es todavía un entrenador de juego. No diagnostica habilidades, no recomienda mapas y no incluye una interfaz web. Su aportación es la infraestructura de datos y la evaluación experimental sobre la que podrán construirse esas funciones.

## El proyecto en cifras

<div align="center">

| Corpus inventariado | Índice Bronze | Silver histórico | Gold definitivo |
| :---: | :---: | :---: | :---: |
| **31.51 GB** | **381,570** | **11.52 M** | **100,000** |
| 821,359 archivos | partidas indexadas | eventos de 1,000 replays | ejemplos de 100 replays |

| Predicción | Procesamiento | Validación |
| :---: | :---: | :---: |
| **−15.63% RMSE** | **1.74×** aceleración | **141** checks E2E |
| frente a velocidad constante | 1,000 replays, 1 vs. 4 hilos | experimento interno de 100 replays |

</div>

El corpus completo fue inventariado y su índice fue ingerido en Bronze; **no se decodificaron todos los replays**. Las cifras de Silver histórico y del experimento definitivo corresponden a ejecuciones con alcances diferentes.

## Arquitectura

El pipeline utiliza una arquitectura por capas para separar la ingesta, la decodificación, la preparación de características y el aprendizaje automático.

<div align="center">
  <img src="results/figures/architecture.svg" alt="Arquitectura de osu! Coach: fuentes, Bronze, Silver, Gold y evaluación" width="820" />
</div>

| Capa | Responsabilidad | Resultado |
| --- | --- | --- |
| **Bronze** | Ingesta del índice CSV mediante Spark, esquema explícito e identidad de fuentes. | Índice Parquet y manifiesto de integridad. |
| **Silver** | Decodificación de `.osr`, preservación de eventos, relojes, ordinales, modificadores y anomalías. | Tablas de replays y frames en Parquet. |
| **Gold** | Segmentación temporal, división por replay y construcción de ventanas causales. | Ejemplos con características y etiquetas para ML. |
| **Evaluación** | Comparación de referencias y regresiones mediante Spark ML. | Predicciones, métricas, modelos y visualizaciones. |

El motor incorpora publicación mediante staging y commits, verificación SHA-256, registro de errores por fuente y reutilización de unidades compatibles e íntegras. Los originales permanecen inmutables. Spark se ejecuta en modo local, con paralelismo dentro de una sola máquina; no se ha validado un clúster físico.

<details>
<summary><strong>Stack tecnológico</strong></summary>

| Tecnología | Uso |
| --- | --- |
| Python 3.12.3 | Implementación del motor y herramientas de ejecución. |
| osrparse 7.0.1 | Interpretación de archivos OSR. |
| PySpark 3.5.7 / Java 11 | Procesamiento paralelo y ejecución de Spark. |
| Spark SQL / DataFrames | Esquemas, transformaciones, agregaciones y uniones. |
| Apache Parquet | Persistencia columnar de datos analíticos. |
| Spark ML | Ajuste y evaluación de regresiones. |
| NumPy / Matplotlib / Jupyter | Análisis exploratorio y visualización. |
| unittest / GitHub Actions | Pruebas automatizadas e integración continua. |

</details>

[Arquitectura detallada](docs/architecture.md) · [Contratos de datos](docs/data_contracts.md)

## Dataset

Fuente: [o!rdr osu standard replay dump — skihikingkevin, Kaggle](https://www.kaggle.com/datasets/skihikingkevin/ordr-replay-dump).

| Componente | Archivos | Tamaño decimal |
| --- | ---: | ---: |
| Índice CSV | 1 | 180.19 MB |
| Replays `.osr` | 381,650 | 23.25 GB |
| Archivos `.npy` | 381,650 | 6.06 GB |
| Beatmaps `.osu` | 58,058 | 2.02 GB |
| **Total** | **821,359** | **31.51 GB** |

Los archivos `.osr` contienen el movimiento registrado del jugador; los `.osu` describen los objetos del mapa. En v0.1 se decodifican replays OSR. Los beatmaps se inventarían, pero todavía no se alinean con la trayectoria; los NPY no se utilizan porque su semántica no se ha validado.

El publicador del dataset declara CC0. La versión remota exacta de la copia local no se certificó. Este repositorio no redistribuye los archivos originales ni las tablas completas de telemetría.

[Adquisición y procedencia](docs/dataset_acquisition.md) · [Exploración inicial](docs/dataset_discovery.md)

## Predicción del cursor

El experimento de v0.1 responde una pregunta concreta: **¿dónde estará el cursor 32 ms después, si solo conocemos su movimiento reciente?**

Se utilizan tres observaciones, incluida el ancla actual, para construir un vector de 17 características causales:

| Características | Cantidad |
| --- | ---: |
| Posición actual X/Y | 2 |
| Desplazamiento X/Y, intervalo y velocidad X/Y recientes | 5 |
| Desplazamiento X/Y, intervalo y velocidad X/Y anteriores | 5 |
| Bits de pulsación M1, M2, K1, K2 y smoke | 5 |
| **Total** | **17** |

El objetivo contiene las coordenadas futuras X/Y. Cuando no existe una observación exactamente a 32 ms, se utiliza interpolación entre observaciones posteriores al ancla, con separación máxima de 50 ms y sin extrapolar. Las observaciones futuras nunca forman parte de las entradas.

La división se realiza por replay antes de construir ventanas: 72 partidas de entrenamiento, 13 de validación y 15 de prueba. Cada replay aporta hasta 1,000 ejemplos. El conjunto definitivo incluye 9,899 etiquetas exactas y 90,101 interpoladas.

Se comparan tres métodos sobre los mismos ejemplos:

- **Persistencia:** conserva la última posición del cursor.
- **Velocidad constante:** prolonga el movimiento más reciente durante 32 ms.
- **Regresión lineal:** aprende dos funciones, una para X y otra para Y, con Spark ML y ajuste exclusivo en entrenamiento.

## Resultados

### Evaluación predictiva

Conjunto de prueba: **15,000 ejemplos de 15 replays**, pertenecientes al experimento definitivo de 100 replays. Todas las métricas están expresadas en unidades de coordenadas del replay; menor es mejor.

| Modelo | Error euclídeo medio | RMSE espacial | p95 de distancia | RMSE macro |
| --- | ---: | ---: | ---: | ---: |
| Persistencia | 25.421 | 37.043 | 77.920 | 36.117 |
| Velocidad constante | 15.924 | 27.109 | 52.736 | 25.564 |
| **Regresión lineal** | **14.892** | **22.871** | **44.918** | **21.718** |

<div align="center">
  <img src="results/figures/models.png" alt="Comparación experimental del error de los modelos" width="720" />
</div>

Frente a velocidad constante, la regresión redujo el error euclídeo medio un **6.48%**, el RMSE espacial un **15.63%** y el p95 aproximadamente un **14.83%**. Las mejoras en las métricas sensibles a errores grandes fueron proporcionalmente mayores que en el error medio. Son resultados descriptivos de esta muestra, no evidencia de superioridad general ni de significancia estadística.

### Procesamiento y rendimiento

Se conservaron nueve mediciones de Silver con tamaños de 24, 100 y 1,000 replays y configuraciones de 1, 2 y 4 hilos/particiones. Para el lote de 1,000:

| Configuración | Tiempo Silver | Replays/s | RSS agregado |
| --- | ---: | ---: | ---: |
| `local[1]` | 169.255 s | 5.908 | 1.247 GiB |
| `local[2]` | 139.971 s | 7.144 | 1.618 GiB |
| `local[4]` | **97.358 s** | **10.271** | 2.081 GiB |

<div align="center">
  <img src="results/figures/benchmarks.png" alt="Benchmarks de procesamiento Silver para distintos tamaños y niveles de paralelismo" width="720" />
</div>

Cuatro hilos redujeron el tiempo observado un **42.48%**, con un aumento del RSS del **66.88%** frente a uno. En el lote de 100, dos hilos fueron más rápidos que cuatro. Esto muestra un compromiso entre rendimiento y recursos, no escalabilidad lineal demostrada.

Las mediciones tienen una repetición por configuración; hilos y particiones variaron juntos y no se controlaron completamente caché ni calentamiento de la JVM. El tiempo Silver excluye el arranque de Spark y la comparación final; RSS incluye esta última y puede contabilizar páginas compartidas más de una vez.

[Informe técnico](docs/technical_report.md) · [Resumen numérico](results/summary.json) · [Benchmarks completos](docs/benchmarks/README.md)

## Comenzar

### 1. Explorar los resultados sin descargar el dataset

Puedes revisar las figuras y métricas publicadas directamente en GitHub o abrir el [notebook de revisión offline](notebooks/02_results_review.ipynb). Este notebook trabaja con agregados y figuras existentes: no requiere iniciar Spark, descargar el corpus ni entrenar modelos.

```bash
git clone https://github.com/amme140905-afk/osu-coach.git
cd osu-coach

python3 -c 'import json; d=json.load(open("results/summary.json")); print(json.dumps(d["models_test"], indent=2))'
```

### 2. Preparar el entorno

El entorno de referencia utiliza Python 3.12.3 y Java 11. Los siguientes comandos están escritos para Linux/macOS; las rutas de activación pueden variar en Windows. Las dependencias están fijadas en el archivo de lock del repositorio.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --no-cache-dir -r requirements-lock.txt
```

Para abrir el notebook offline:

```bash
.venv/bin/jupyter notebook notebooks/02_results_review.ipynb
```

### 3. Configurar el dataset

Descarga y extrae el corpus siguiendo la [guía de adquisición](docs/dataset_acquisition.md). Después crea tu configuración local:

```bash
cp configs/example.toml configs/local.toml
```

Edita `paths.input` para señalar el dataset descomprimido y `paths.output` para señalar un directorio existente, escribible y separado de los originales. Conserva suficiente espacio para salidas Parquet, temporales de Spark y staging. El perfil local no debe publicarse.

[Guía de configuración](configs/README.md)

### 4. Ejecutar el pipeline

Comienza con una comprobación del entorno y un experimento pequeño. Ejecuta los comandos secuencialmente desde la raíz del repositorio, usando un directorio de salida nuevo para reproducir experimentos.

```bash
# Verificar el entorno Spark
.venv/bin/python scripts/smoke_spark.py --config configs/local.toml

# Piloto con 24 replays seleccionados por cobertura de modificadores
.venv/bin/python scripts/run_pipeline.py \
  --config configs/local.toml \
  --selection discovery --size 24 --experiment discovery24 --threads 2

# Experimento completo con los primeros 100 replays del índice
.venv/bin/python scripts/run_pipeline.py \
  --config configs/local.toml \
  --selection first --size 100 --experiment first100 --threads 2
```

<details>
<summary><strong>Procesar Silver con 1,000 replays</strong></summary>

```bash
.venv/bin/python scripts/run_pipeline.py \
  --config configs/local.toml \
  --selection first --size 1000 --experiment silver1000 \
  --threads 2 --silver-only
```

Este comando genera Silver, no Gold ni modelos. `first` selecciona un prefijo del índice, no una muestra aleatoria. El motor registra las ejecuciones en `$OUTPUT_ROOT/reports/runs` y mantiene el control de la última ejecución en `$OUTPUT_ROOT/control/latest_run.json`.

</details>

### 5. Validar y visualizar

```bash
.venv/bin/python -m unittest discover -s tests/unit -v
python3 scripts/validate_scaffold.py
```

Para ejecutar la auditoría independiente, sustituye las variables por las rutas del JSON de ejecución confirmada y del nuevo informe de auditoría:

```bash
.venv/bin/python scripts/validation/audit_pipeline.py \
  --config configs/local.toml --run "$RUN_REPORT" --output "$AUDIT_REPORT"
```

<details>
<summary><strong>Regenerar el notebook Spark y las figuras</strong></summary>

Define `EVALUATION_JSON` con la ruta del JSON de evaluación existente y `OUTPUT_NOTEBOOK` con una nueva ruta de salida.

```bash
.venv/bin/python scripts/execute_notebook.py \
  --config configs/local.toml \
  --evaluation "$EVALUATION_JSON" --output "$OUTPUT_NOTEBOOK"

# Alternativa: generar las figuras desde la evaluación
.venv/bin/python scripts/ml/create_report.py \
  --config configs/local.toml --evaluation "$EVALUATION_JSON"
```

</details>

## Estructura del repositorio

```text
osu-coach/
├── .github/workflows/    # Integración continua
├── configs/             # Configuración de recursos y experimentos
├── docs/                # Arquitectura, contratos, informes y auditorías
├── notebooks/           # Análisis Spark y revisión offline
├── results/             # Métricas agregadas y figuras publicables
├── scripts/             # Ejecución, validación y análisis
├── src/osu_coach/       # Implementación del motor de datos
├── tests/               # Pruebas automatizadas
├── pyproject.toml
└── requirements-lock.txt
```

## Calidad y reproducibilidad

| Evidencia registrada | Resultado |
| --- | --- |
| Pruebas unitarias | 50 aprobadas |
| Auditoría del experimento definitivo de 100 replays | 141 comprobaciones aprobadas |
| Benchmarks Silver | 9 casos completados y auditados |
| Auditoría de benchmarks | 450 archivos Parquet verificados |
| Notebook Spark | 5 celdas, 0 errores, 11 figuras |
| Notebook offline | 8 celdas, 0 errores, 11 figuras |

La auditoría comprueba esquemas, conteos, claves, integridad, reconstrucción causal, particiones y predicciones de referencia. Los resultados públicos son agregados; los artefactos completos de telemetría y modelos permanecen en almacenamiento local.

[Auditoría final](docs/validation/delivery100_audit.json) · [Validación](docs/validation/stage2_validation.md) · [Evidencia de notebooks](results/notebook_execution.json)

## Límites del alcance

- El experimento predictivo cubre 100 de los 381,650 OSR inventariados (~0.0262%). Silver de 1,000 replays es evidencia histórica y sus artefactos externos no se verificaron nuevamente al cierre.
- El muestreo por prefijo no es representativo del corpus completo. Separar por replay evita mezclar ventanas de una misma partida, pero no garantiza generalización a jugadores o mapas desconocidos.
- El horizonte corresponde al reloj grabado; los modificadores temporales y geométricos todavía no se normalizan mediante una política validada.
- La mayoría de las etiquetas Gold son interpoladas, no mediciones exactas en el instante objetivo.
- No se ha probado escalamiento en un clúster físico ni se dispone de benchmarks repetidos para estimar variabilidad.

## Roadmap

| Etapa | Objetivo | Estado |
| --- | --- | --- |
| **v0.1 — Data Engine** | Ingesta, telemetría, almacenamiento, características y baselines reproducibles. | Implementado |
| **Beatmap-aware analytics** | Alinear replays con objetos del mapa y estudiar patrones de movimiento. | Propuesto |
| **Skill modeling** | Representaciones de aim, timing, stamina y otros patrones, con validación apropiada. | Propuesto |
| **Player profiles** | Seguimiento longitudinal mediante replays personales. | Propuesto |
| **Training recommendations** | Sugerencias de entrenamiento y mapas a partir de perfiles validados. | Propuesto |
| **Platform** | API e interfaz de análisis para jugadores. | Propuesto |

Las etapas futuras describen la dirección del proyecto, no funciones disponibles ni fechas de entrega comprometidas.

## Documentación

| Recurso | Contenido |
| --- | --- |
| [Informe técnico](docs/technical_report.md) | Metodología, resultados, validación y limitaciones. |
| [Arquitectura](docs/architecture.md) | Diseño del sistema y responsabilidades de las capas. |
| [Contratos de datos](docs/data_contracts.md) | Esquemas y semántica de los registros. |
| [Dataset](docs/dataset_acquisition.md) | Procedencia e instrucciones de adquisición. |
| [Benchmarks](docs/benchmarks/README.md) | Mediciones, metodología y auditoría. |
| [Notebook offline](notebooks/02_results_review.ipynb) | Exploración de resultados publicados. |
| [Notebook Spark](notebooks/01_data_engine_results.ipynb) | Análisis sobre las salidas del motor. |
| [Referencia de entrega](docs/delivery_reference.md) | Evidencia y recursos de la primera versión. |

---

<div align="center">

**osu! Coach · v0.1**

Proyecto iniciado en la asignatura Big Data de Ingeniería en Inteligencia Artificial, IPN – UPIIT (2026).

*Primero, entender los datos. Después, entender al jugador.*

Proyecto independiente, sin afiliación oficial con osu! ni sus desarrolladores.

</div>
