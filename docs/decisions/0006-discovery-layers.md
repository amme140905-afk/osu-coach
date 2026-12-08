# ADR-0006 — Capas y recuperación mínimas tras Discovery

Estado: propuesta para revisión del Lead. Fecha: 2026-12-07.

## Contexto

La entrega universitaria es el 2026-12-08. Discovery inspecciona datos reales bajo
presupuesto acotado; existe poco disco de trabajo y no se permite duplicar raw,
procesar masivamente ni entrenar. Inventario físico no equivale a validación del
contenido. El stack v0.1 y los requisitos incrementales permanecen fijados.

## Decisión propuesta

Bronze conserva inventario, procedencia, índice y localizadores, referenciando raw
inmutable. Silver publica replays/frames tipados con deltas y orden originales y
linaje de eventos; Gold contiene features causales y ejemplos con split persistido.
Mapas/objetos son enriquecimiento condicionado al hash recalculado. Los derivados
NPY y métricas del índice requieren validación de significado antes de reutilizarlos.

Usar JSON/JSONL de biblioteca estándar para control y Parquet para analítica.
Un único coordinador/publicador escribe staging acotado por lote. El commit enumera
archivos y unidades validadas; un snapshot enumera commits compatibles sin repetir
unidades. Solo snapshots confirmados son visibles al consumidor. Publicación local
por rename/reemplazo en el mismo filesystem requiere prueba de interrupción antes
de declararse garantía; configuración que cruza filesystems se rechaza inicialmente.

La identidad es SHA-256 de fuente + etapa/versiones/configuración semántica.
Separar hashes nativos, alias de rutas, intentos y resultados efectivos. Reutilizar
solo commits íntegros, registrar fallos y verificar conteos independientemente.

## Consecuencias

No se copia raw ni se introduce base de datos, Delta, broker u orquestador remoto.
La primera versión no admite publicadores concurrentes al mismo destino. El control
se fragmenta por lotes para no crear un manifiesto gigante en memoria. Un cambio
semántico genera versión nueva; los commits históricos no se mutan.

El coste de conservar eventos, calidad y procedencia se mide en muestra antes de
presupuestar escala. Si falta espacio se acota el piloto o cambia el destino con
autorización; no se borra el dataset para ganar espacio.

## Verificación pendiente

Fixtures de tiempo/teclas/sentinelas, esquema y roundtrip Parquet, A -> A+B,
repetición sin duplicados, interrupción antes/después del commit y corrupción de
salida. Validación recalcula claves/conteos/checksums con ruta independiente.

Evidencia y contratos: [Discovery](../dataset_discovery.md),
[arquitectura](../architecture.md), [contratos](../data_contracts.md).

## Ajuste a evidencia final

381,570 filas únicas resuelven OSR/NPY/OSU;80 OSR/NPY por tipo y cinco mapas carecen
de índice. Dos mapas vacíos deben clasificarse invalid. Hash índice replayHash es
contentMD5OSR 24/24, no header_replay_hash0/24. Guardarlos separados. El parser
omite eventos iniciales con offsets hasta 34,798 ms: Silver conserva raw y ordinales,
Gold segmenta discontinuidades y preserva linaje de labels. Coordenadas fuera del
playfield y keyboard sin mousebit no invalidan archivos. Full queda bloqueado por
presupuesto de disco; mantener piloto acotado antes de cualquier escala.
