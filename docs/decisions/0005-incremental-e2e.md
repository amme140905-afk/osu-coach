# ADR-0005 — Batch incremental y prioridad de extremo a extremo

Estado: requisitos aceptados por instrucción del usuario; mecanismo propuesto
pendiente de revisión. Fecha: 2026-12-07.

Contexto: v0.1 necesita recuperación verificable y evidencia de Big Data, manteniendo
el stack y evitando optimizaciones prematuras. Estructura del dataset desconocida.

Decisión: batch incremental con identidad de contenido/etapa/versión/configuración,
commits y manifiestos de salidas validadas, reintentos trazables y vista sin duplicados.
Configuración centralizada; decoder independiente de Spark. Registrar archivos,
bytes, replays y frames efectivos separados de intentos y reutilización. Validation
recalcula integridad y resultados de forma independiente.

Completar primero un recorrido funcional en muestra con el stack ya previsto;
después medir tamaños/paralelismo, justificar optimizaciones y escalar. No agregar
tecnologías sin necesidad demostrada y ADR. Preservar semántica/procedencia para
versiones futuras sin implementar sus funcionalidades.

Consecuencias: control durable mínimo dentro del filesystem actual, publicación con
un solo escritor, pruebas de fallos/reinicio y métricas deduplicadas. El mecanismo
físico depende del filesystem inspeccionado; no prometer atomicidad universal.
Alternativas descartadas para esta fase: append ciego de runs, conteos basados solo
en acumuladores y optimización previa a un recorrido funcional.

Aceptación: pruebas incrementales y recuperación en P3/P5; matriz y auditoría en P6.
