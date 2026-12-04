"""
Actividad 2: El Superhéroe Menos Popular
----------------------------------------
Busca a los personajes más oscuros: los que tienen solamente 1 conexión.

Pasos:
  1. Cargar Marvel+Names y el resultado de conteos (Actividad 1) como DataFrames.
  2. Filtrar los registros donde el número de co-apariciones sea igual a 1.
  3. Hacer un join entre el DataFrame de "solitarios" y el de nombres.
  4. Imprimir la lista de nombres.

Extra (opcional): calcular el mínimo real de conexiones y filtrar por ese
valor de forma dinámica, en lugar de asumir que es 1.

Ejecutar desde la raíz del proyecto (de preferencia después de la Actividad 1):
    python3 src/actividad2_menos_popular.py
"""

import pyspark.sql.functions as func

from utils import (
    ESQUEMA_CONTEOS,
    RUTA_CONTEOS,
    cargar_nombres,
    contar_apariciones,
    crear_sesion,
)


def cargar_conteos(spark):
    """
    Carga el conteo de la Actividad 1 como DataFrame (id, count).
    Si todavía no existe, lo calcula con RDDs para que el script no falle.
    """
    if RUTA_CONTEOS.exists():
        print("Cargando conteos desde resultados/ (Actividad 1)...")
        return spark.read.csv(str(RUTA_CONTEOS), header=True, schema=ESQUEMA_CONTEOS)

    print("No se encontraron resultados de la Actividad 1; calculando conteos...")
    return spark.createDataFrame(contar_apariciones(spark), schema=ESQUEMA_CONTEOS)


def imprimir_lista(titulo, df_con_nombres):
    """Imprime la lista de nombres de un DataFrame (id, nombre, count)."""
    filas = df_con_nombres.orderBy("nombre").collect()
    print("\n" + "=" * 60)
    print(f"  {titulo}")
    print("=" * 60)
    if not filas:
        print("  (no hay personajes que cumplan la condición)")
    for fila in filas:
        print(f"  - {fila['nombre']} (ID {fila['id']}, {fila['count']} aparición(es))")
    print(f"\n  Total: {len(filas)} personaje(s)")


def main():
    spark = crear_sesion("Marvel-Actividad2-MenosPopular")

    # Paso 1: cargar ambos DataFrames
    nombres_df = cargar_nombres(spark).cache()
    conteos_df = cargar_conteos(spark).cache()

    # Paso 2: filtrar los "solitarios" (exactamente 1 co-aparición)
    solitarios_df = conteos_df.filter(func.col("count") == 1)

    # Paso 3: join con los nombres
    solitarios_con_nombres = solitarios_df.join(nombres_df, on="id", how="inner")

    # Paso 4: imprimir la lista
    imprimir_lista("ACTIVIDAD 2 - SUPERHÉROES CON SOLO 1 CONEXIÓN", solitarios_con_nombres)

    # Extra: mínimo real calculado dinámicamente
    minimo_real = conteos_df.agg(func.min("count")).first()[0]
    print(f"\n[Extra] Mínimo real de co-apariciones en el dataset: {minimo_real}")
    menos_populares = (
        conteos_df.filter(func.col("count") == minimo_real)
        .join(nombres_df, on="id", how="inner")
    )
    imprimir_lista(
        f"EXTRA - SUPERHÉROES CON EL MÍNIMO REAL ({minimo_real})", menos_populares
    )

    spark.stop()


if __name__ == "__main__":
    main()
