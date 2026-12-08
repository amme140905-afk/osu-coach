# ADR-0008 — Compatibilidad de almacenamiento local bajo bloqueo NTFS

Estado: corrección de runtime implementada; auditoría 100 PASS 141 checks; benchmarks pendientes.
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
