# Registro de decisiones — v0.1

Actualización: 2026-12-07. Etapa 2 autorizada; E2E 24/100 y Silver 1,000 ejecutados.
Auditorías 24/100 PASS (135/141 checks);50 unitarios PASS. Sin Gold/modelos de 1,000.
Pendientes benchmarks, notebook final, video y publicación final del código.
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

| [0008](decisions/0008-storage-workaround.md) | Runtime corregido; auditoría 100 PASS; bench pendientes | LocalFileSystem sin sidecars CRC, SHA-256 y scratch opcional |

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
| 100 y1,000 | E2E100 y Silver 1,000 ejecutados; sin Gold/modelos de 1,000 |
| Benchmarks | Tamaños y paralelismo con entradas fijas, tiempos, bytes y equivalencia lógica |
| Escala mayor | Tiempo/disco medidos compatibles con la entrega; no obligación de full |
| Publicación | Informe/figuras agregadas, reproducción y revisión de privacidad/alcance |

Ver [contratos](data_contracts.md), [arquitectura](architecture.md),
[informe técnico](technical_report.md) y [plan](implementation-plan.md).

Repositorio público creado: [amme140905-afk/osu-coach](https://github.com/amme140905-afk/osu-coach).
El código y la evidencia finales se preparan para publicación; existencia del repo
no equivale a entrega completa del código o video.
