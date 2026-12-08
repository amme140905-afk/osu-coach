# ADR-0002 — Batch, Parquet y procedencia

Estado: propuesta para revisión, 2026-12-07.

Contexto: dataset anunciado de unos 30 GB cuya estructura aún no se conoce.
Decisión propuesta: PySpark batch, raw inmutable, tablas normalizadas y features
Parquet, cuarentena y manifiestos por ejecución. Beatmaps son una rama opcional.
Alternativas: streaming/servicios añaden operación sin necesidad de actualización
continua; un proceso Python único no satisface por sí solo la meta de Big Data.
Consecuencias: contratos versionados y publicación completa; costo de expansión
medido con piloto. Particionado y adaptador físico quedan pendientes del inventario.
Aceptación: revisión del responsable más resultados del piloto P3.
