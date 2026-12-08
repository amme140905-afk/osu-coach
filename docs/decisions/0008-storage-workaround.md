# ADR-0008 — Compatibilidad de almacenamiento local bajo bloqueo NTFS

Estado: mitigación parcial de runtime implementada; auditorías externas PASS;
bloqueo general de I/O NTFS persiste. Benchmarks 9/9 PASS auditados; recuperación local final completada y auditada 141 checks PASS.
Fecha: 2026-12-07.

## Contexto

El disco externo NTFS3 superó prueba acotada de lectura/escritura, fsync y rename.
Los recorridos completos 24/100 y Silver 1,000 guardaron resultados confirmados.
Después se observaron bloqueos de I/O en trabajo intensivo y comprobación CRC.
Una prueba pequeña no garantiza comportamiento bajo carga de shuffle.

## Decisión final

Mantener Hadoop LocalFileSystem compatible con Spark MLlib y establecer
getLocal(conf).setVerifyChecksum(False)/setWriteChecksum(False). Mantener SHA-256 de
Parquet en commits y de artefactos Gold/modelos como comprobación explícita.
No configurar RawLocalFileSystem global: LinearRegressionModel.load depende de
getLocal y realiza un cast a LocalFileSystem. El lector independiente puede usar
RawLocal y contrastar coeficientes Parquet para evitar reutilizar el camino del modelo.

Permitir spark.scratch_path interno opcional, disjunto del dataset, con protección
ante symlinks y presupuesto de reservas. Es un recurso operativo, no cambia hashes
semánticos de datos/modelos. Un único job pesado mantiene lock. Las salidas de
producción permanecen externas; benchmarks provisionales usan destino local acotado
(~1 GB) sin asumir rendimiento equivalente a almacenamiento externo.

## Consecuencias y aceptación

No cambia stack ni formato. Las comprobaciones independientes usan SHA-256 en vez
de confiar exclusivamente en sidecars CRC. No borrar archivos ajenos, fuente ni
resultados confirmados. Documentar filesystem/scratch/paralelismo al comparar tiempos.
50 pruebas unitarias de configuración/contratos pasan, incluidas protecciones de
scratch. La auditoría 100 final pasó 141 checks tras el workaround; la matriz comparativa
sigue pendiente. El bloqueo previo no equivalía a PASS ni a corrupción confirmada. Actualizar informe con resultados medidos finales.

## Incidente persistente y recuperación acotada

Desactivar CRC y mover scratch evita una dependencia de sidecars/shuffle, pero
no resuelve el comportamiento general del volumen NTFS: también se observaron
bloqueos al leer JSON y PNG pequeños. No atribuir la solución completa a scratch
ni considerar el disco estable por una prueba acotada de fsync/rename.

Las salidas externas de 24/100 y Silver 1,000 conservan sus auditorías PASS y su
valor histórico. No se borran ni se reescriben para eludir el incidente. El dataset
original permanece intacto. Después de la matriz de nueve benchmarks completada, se ejecuta
un recorrido completo local de 100 reutilizando Silver del caso n100-p2-r0.
El objetivo es obtener modelos, notebook/figuras y artefactos de entrega que no
dependan del acceso al volumen externo. No requiere decodificar todo el corpus.

Presupuesto observado antes de iniciarlo:unos 13 GB internos libres y alrededor de
150 MB adicionales previstos para ese recorrido, con reserva obligatoria mantenida.
Es una previsión acotada, no medición de salida ya creada. Verificar recursos y
checksums del snapshot reutilizado; nuevos manifests declaran filesystem/scratch
local y alcance exacto. Un único job intensivo continúa bajo lock. No cambiar
identidad semántica por trasladar recursos operativos.

Estado de esta recuperación:completada 60.058 s, reutilización 100/100 Silver,
cero frames nuevos, auditoría final 141 checks PASS. Publicar los resultados locales solo cuando el recorrido y la
auditoría correspondiente terminen; el historial externo no sustituye esa prueba.

Benchmark final:[nueve casos y auditoría](../benchmarks/README.md),9/9 PASS;
450 Parquet y 1,015,682,574 bytes verificados. Una repetición, caché probablemente
caliente, orden/JIT y destino interno limitan la interpretación.

Resultado de recuperación:36,363,956 bytes Silver de 100 unidades,100,000 ejemplos
Gold y métricas iguales al histórico dentro de 1e-11.
[Auditoría final](../validation/delivery100_audit.json). Notebook 01 Spark completado 5 celdas/0 errores/11 PNG; video de exposición a cargo del autor del proyecto.

Notebooks finales: 01 Spark PASS 5 celdas/0 errores/11 PNG y 02 offline PASS 8/0/11;
CI verificada en entorno limpio. Video de exposición a cargo del autor del proyecto.
