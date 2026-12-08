# Configuración del Data Engine

Copiar `example.toml` a `local.toml` y editar rutas antes de ejecutar. `local.toml`
se excluye de Git. El cargador `osu_coach.config.load_config` lee un único archivo
TOML explícito; la CLI permite cambiar tamaño, selección y paralelismo.

| Sección | Parámetros efectivos |
| --- | --- |
| config_version | Versión de configuración registrada |
| paths | input y output; deben existir y ser disjuntos, incluidos enlaces simbólicos |
| resources | Reservas mínimas de disco interno y del volumen de salida |
| spark | master local[1..4], partitions, driver_memory y scratch_path opcional |
| processing | batch_size, máximos de archivo/payload/LZMA y semilla |
| ml | Horizonte, historia, gaps, límite de ejemplos/replay, semilla y regresión |

Bronze, Silver, Gold, control, modelos, informes y benchmarks se derivan de output.
El scratch predeterminado es output/tmp; `spark.scratch_path` permite un disco
local más rápido, siempre fuera del dataset. Los notebooks usan este mismo archivo.
No se componen perfiles parciales: configs/data y configs/ml son reservas históricas.

El fingerprint semántico incluye versión, límites de decodificación y parámetros ML.
Cambiar recursos, ruta de scratch o tamaño de lote no invalida la decodificación
compatible. Los manifiestos de cada etapa registran las versiones de decoder/esquema
junto con las selecciones efectivas. Los límites excedidos producen errores explícitos.

El runtime fuerza filesystem local, conserva Hadoop LocalFileSystem compatible con
Spark ML y desactiva sus sidecars CRC por bloqueos observados en NTFS. La integridad
Parquet se valida mediante SHA-256 en los commits del proyecto.
No se cambia el montaje ni se modifica el dataset original. Un lock impide trabajos
intensivos simultáneos dentro de la misma raíz de salida; coordinar también trabajos
que usen raíces distintas. Revisar reservas antes de iniciar y durante benchmarks.
