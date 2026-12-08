# Referencia técnica de entrega — 8 de diciembre de 2026

Repositorio: [amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach).
Informe definitivo: [technical_report.md](technical_report.md).

## Qué entregar

ZIP final del repositorio y su SHA-256; informe con su directorio de figuras;
notebooks, código, README, dependencias, configuración portable, tests y evidencias
agregadas. No incluir dataset, configuración privada, entorno virtual o agentes.
Los modelos completos y la telemetría individual se conservan internamente con
checksums; no se redistribuyen. Fuente: Kaggle, `skihikingkevin/ordr-replay-dump`, con CC0 declarado por el publicador;
ver [adquisición](dataset_acquisition.md).

## Mostrar funcionamiento sin nuevos experimentos

Desde la raíz del repositorio:

```bash
python3 scripts/validate_scaffold.py
python3 -c 'import json; d=json.load(open("results/summary.json")); print(json.dumps(d["models_test"], indent=2))'
python3 -c 'import json; d=json.load(open("docs/validation/delivery100_audit.json")); print(d["status"], len(d["checks"]))'
.venv/bin/jupyter notebook notebooks/02_results_review.ipynb
```

Notebook 02 solo consume agregados/PNG; no inicia Spark ni entrena. Abrir también
`results/figures/models.png`, `benchmarks.png` y `architecture.svg`. Notebook 01
requiere configuración y datos internos; su ejecución anterior está documentada.
Los comandos completos del README son reproducción futura y generan salidas nuevas.

## Módulos e interacción

| Módulo | Función y siguiente etapa |
| --- | --- |
| `config`, `runtime` | Rutas, límites, lock y sesión para todos los stages |
| `ingestion.engine` | CSV Bronze, selección y coordinación Silver |
| `decoding.osr` | OSR a eventos/metadata sin Spark; alimenta Silver |
| `contracts.schemas` | Tipos versionados para escritores/lectores |
| `storage.commits` | Staging, checksums, publicación y reutilización |
| `features.engine` | Silver a splits, segmentos y ventanas Gold |
| `baseline.engine` | Gold a referencias, regresiones X/Y y evaluación |
| `analysis.report` | Agregados/figuras para informe y notebooks |
| `scripts/validation` | Comprobación independiente y evidencias |

## Métricas definitivas

Test interno: 15 replays, 15,000 ejemplos; unidades del replay, menor es mejor.

| Modelo | MAE X | MAE Y | Euclídeo medio | RMSE espacial | p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Persistencia | 17.072618 | 15.396625 | 25.420814 | 37.042654 | 77.919676 |
| Velocidad constante | 10.588908 | 9.657934 | 15.923597 | 27.108590 | 52.736377 |
| Regresión lineal | 9.932031 | 9.098642 | 14.891854 | 22.870902 | 44.917507 |

## Benchmarks definitivos

Tiempo Silver en segundos, una repetición por celda:

| Replays | 1 hilo | 2 hilos | 4 hilos |
| --- | ---: | ---: | ---: |
| 24 | 7.974 | 4.166 | 3.652 |
| 100 | 17.284 | 15.258 | 17.464 |
| 1,000 | 169.255 | 139.971 | 97.358 |

Para 1,000: 5.908 / 7.144 / 10.271 replays/s. RSS árbol: 1.247 / 1.618 / 2.081 GiB;
puede duplicar páginas compartidas. [Método completo](benchmarks/README.md).

## Límites que deben quedar claros

- Corpus inventariado **31.51 GB**; índice ingerido **381,570 partidas**; no corpus
  completo decodificado.
- Silver histórico **1,000 replays**, sin Gold/modelos de 1,000; artefactos externos
  no verificables actualmente. Experimento interno definitivo **100 replays**,
  **100,000 ejemplos**, **141 checks PASS**, reutilizando Silver interno existente.
- Muestra por prefijo/cobertura, split por replay; no garantiza jugadores/mapas nuevos.
- **90.101%** de labels seleccionados interpolados; horizonte 32 ms del reloj grabado.
  Predicción del cursor no equivale a diagnóstico de habilidad o recomendaciones.
- Spark local, una repetición por benchmark, caché/JIT sin controlar.
- Problemas de almacenamiento limitaron la escala; entrega y comprobaciones finales
  usan exclusivamente datos internos. HDD excluido y recuperación pospuesta.
