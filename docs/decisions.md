# Registro de decisiones — v0.1

Actualización: 2026-12-07. Etapa 2 autorizada; E2E 24/100 y Silver 1,000 ejecutados.
Auditorías 24/100 PASS (135/141 checks);50 unitarios PASS. Sin Gold/modelos de 1,000.
Benchmarks 9/9 PASS; notebook 02 offline8 celdas/0 errores/11 PNG; código inicial
94 archivos publicado y CI inicial PASS. Recuperación E2E 100 local completada 60.058 s y auditada 141 checks PASS.
Notebooks 01/02 PASS. El video de exposición lo graba el autor y no forma parte del paquete de software.
No se ha procesado el corpus completo.

| ADR | Estado actual | Decisión |
| --- | --- | --- |
| [0001](decisions/0001-scope.md) | Alcance mantenido | Data Engine, sin UI/API/usuarios/redes profundas/recomendaciones |
| [0002](decisions/0002-batch-parquet.md) | Implementado; smoke real | Spark local batch, Parquet y trazabilidad |
| [0003](decisions/0003-baseline.md) | Implementado en muestra | h=32 ms, evaluación causal, split por replay, referencias y dos regresiones |
| [0005](decisions/0005-incremental-e2e.md) | Implementado y recuperación auditada | Commits verificables, incremental y prioridad end-to-end |
| [0006](decisions/0006-discovery-layers.md) | Diseño concretado por 0007 | Bronze/Silver/Gold, raw inmutable y control mínimo local |
| [0007](decisions/0007-stage2.md) | Implementado E2E 24/100 y Silver 1,000 | Disco externo, runtime local fijado y recorrido con modelos/figuras |

Los ADR previos conservan su estado histórico; este registro y 0007 describen el
estado actual. No convertir un resultado de muestra en validación del corpus.

| [0008](decisions/0008-storage-workaround.md) | Runtime corregido; auditoría100 y9bench PASS; I/O externo persiste | LocalFileSystem sin sidecars CRC, SHA-256 y scratch opcional |

## Resoluciones basadas en evidencia

- 381,570 replayHash únicos;80 OSR y 80 NPY sin índice. Mapas: 58,053 referenciados
  de 58,058, cinco sin índice, dos vacíos. Localización por nombre no prueba hash.
- source_md5 de OSR coincide con replayHash índice 24/24; header_replay_hash difiere.
  SHA-256 permanece identidad. Mods del header son autoridad; discrepancias se marcan.
- Silver conserva eventos omitidos por osrparse, ordinal raw y relojes separados.
  No recortar coordenadas ni exigir mousebit con keyboard; dt<=0 limita derivadas.
- Los 42 campos se conservan en fuente original. Bronze publicado elimina 3 sensibles
  y añade schema_version. No hay tabla beatmaps/objects ni alineación implementada.
- Gold limita ejemplos por configuración experimental, usa fullscope Silver y
  split por replay porque no hay ID estable de jugador establecido. Métricas de
  rendimiento del índice y NPY no son features del modelo.
- Disco externo NTFS3 con 1.52 TB libres cambia la viabilidad anterior. Ya hay piloto
  funcional; full depende de mediciones nuevas, no de proyección sesgada Discovery.

## Puertas restantes

| Trabajo | Evidencia necesaria |
| --- | --- |
| Integridad del alcance medido | PASS24/100 y recuperación sintética; no extrapolar a corpus |
| 100 y1,000 | E2E 100 y Silver 1,000 ejecutados; sin Gold/modelos de 1,000 |
| Benchmarks | 9/9 PASS,450 Parquet auditados;una repetición y límites de caché/RSS declarados |
| Escala mayor | Tiempo/disco medidos compatibles con la entrega; no obligación de full |
| Publicación | Informe/figuras agregadas, reproducción y revisión de privacidad/alcance |

Ver [contratos](data_contracts.md), [arquitectura](architecture.md),
[informe técnico](technical_report.md) y [plan](implementation-plan.md).

Repositorio público creado: [amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach).
Código y evidencia final publicados con CI PASS. La recuperación local tiene [auditoría final 141 PASS](validation/delivery100_audit.json);
Notebook 01 Spark verificado; video de exposición a cargo del autor del proyecto.

Benchmark: [método y resultados](benchmarks/README.md).9 casosPASS no convierten
la extrapolación full en compromiso:10.3–17.9 h y ~111 GiB son órdenes de magnitud
sesgados por primer N. Producción externa y benchmark interno tienen I/O distinto.

Notebooks verificados: 01 Spark, 5 celdas/0 errores/11 PNG; 02 offline, 8 celdas/0 errores/11 PNG.
Evidencia: [notebook_execution.json](../results/notebook_execution.json).
El video de exposición lo graba el autor del proyecto y queda fuera de esta entrega de software.

## Cierre definitivo — 8 de diciembre de 2026

Se congela v0.1 para la entrega: código y resultados experimentales permanecen
intactos; solo se consolida documentación y evidencia de disponibilidad/integridad.
El HDD externo queda fuera de uso y su recuperación se pospone. La entrega usa
Bronze completo y E2E interno auditado de 100 replays; Silver 1,000 se describe como
evidencia histórica, sin afirmar integridad actual de los artefactos externos.
No se amplía cobertura, no se entrena ni se ejecutan nuevos benchmarks.

La fuente del corpus queda identificada por el propietario como Kaggle
`skihikingkevin/ordr-replay-dump`; la API declara CC0. Se conserva metadato de
procedencia sin redistribuir originales. Los perfiles longitudinales y demás
objetivos futuros siguen fuera de v0.1.
