"""
Actividad 1: El Superhéroe Más Popular
--------------------------------------
Popularidad = número total de co-apariciones de un personaje en Marvel+Graph.

Pasos:
  1. Cargar Marvel+Graph como texto.
  2. flatMap para separar los IDs, map para crear (ID, 1), reduceByKey para sumar.
  3. Ordenar y obtener el ID con más apariciones (sortBy / top).
  4. Cruzar ese ID con Marvel+Names para obtener el nombre.

Además guarda el conteo en resultados/conteos_apariciones (CSV) para que
la Actividad 2 lo cargue como DataFrame.

Ejecutar desde la raíz del proyecto:
    python3 src/actividad1_mas_popular.py
"""

import pyspark.sql.functions as func

from utils import (
    ESQUEMA_CONTEOS,
    RUTA_CONTEOS,
    cargar_nombres,
    contar_apariciones,
    crear_sesion,
)

TOP_N = 10


def main():
    spark = crear_sesion("Marvel-Actividad1-MasPopular")

    # Pasos 1 y 2: conteo de apariciones con RDDs (flatMap -> map -> reduceByKey)
    conteos_rdd = contar_apariciones(spark).cache()

    # Paso 3: el más popular con top() (acción) ...
    id_mas_popular, apariciones = conteos_rdd.top(1, key=lambda par: par[1])[0]

    # ... y el ranking completo con sortBy() (transformación) + take() (acción)
    ranking_top = conteos_rdd.sortBy(lambda par: par[1], ascending=False).take(TOP_N)

    # Paso 4: cruzar con los nombres
    nombres_df = cargar_nombres(spark).cache()
    fila_nombre = nombres_df.filter(func.col("id") == id_mas_popular).first()
    nombre_mas_popular = fila_nombre["nombre"] if fila_nombre else "(nombre no encontrado)"

    print("\n" + "=" * 60)
    print("  ACTIVIDAD 1 - EL SUPERHÉROE MÁS POPULAR")
    print("=" * 60)
    print(f"  {nombre_mas_popular} (ID {id_mas_popular})")
    print(f"  Co-apariciones: {apariciones}")
    print("=" * 60)

    # Top N con nombres usando un join de DataFrames
    ranking_df = spark.createDataFrame(ranking_top, schema=ESQUEMA_CONTEOS)
    ranking_con_nombres = (
        ranking_df.join(nombres_df, on="id", how="left")
        .orderBy(func.col("count").desc())
        .select("id", "nombre", "count")
    )
    print(f"\nTop {TOP_N} superhéroes más populares:")
    ranking_con_nombres.show(TOP_N, truncate=False)

    # Guardar el conteo completo para la Actividad 2
    conteos_df = spark.createDataFrame(conteos_rdd, schema=ESQUEMA_CONTEOS)
    (
        conteos_df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(RUTA_CONTEOS))
    )
    print(f"Conteos guardados en: resultados/{RUTA_CONTEOS.name}/")

    spark.stop()


if __name__ == "__main__":
    main()
