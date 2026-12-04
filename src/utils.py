"""
utils.py
--------
Funciones compartidas por las tres actividades del Proyecto 2 (Marvel).

- Rutas RELATIVAS al proyecto (sin rutas absolutas de la computadora local).
- Creación de la sesión de Spark.
- Lectura de Marvel+Names y Marvel+Graph.
- Conteo de co-apariciones con flatMap -> map -> reduceByKey.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# --------------------------------------------------------------------------
# Rutas (relativas a la carpeta raíz del proyecto)
# --------------------------------------------------------------------------
RAIZ_PROYECTO = Path(__file__).resolve().parent.parent
DIR_DATOS = Path(os.environ.get("MARVEL_DATOS", RAIZ_PROYECTO / "DATOS" / "superhero"))
RUTA_NOMBRES = DIR_DATOS / "Marvel+Names"
RUTA_GRAFO = DIR_DATOS / "Marvel+Graph"
DIR_RESULTADOS = RAIZ_PROYECTO / "resultados"
RUTA_CONTEOS = DIR_RESULTADOS / "conteos_apariciones"

# Esquema del DataFrame de nombres
ESQUEMA_NOMBRES = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("nombre", StringType(), nullable=True),
])

# Esquema del DataFrame de conteos
ESQUEMA_CONTEOS = StructType([
    StructField("id", IntegerType(), nullable=False),
    StructField("count", IntegerType(), nullable=False),
])


def crear_sesion(nombre_app):
    """Crea (o reutiliza) una SparkSession local usando todos los núcleos."""
    spark = (
        SparkSession.builder
        .appName(nombre_app)
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")  # menos ruido en consola
    return spark


def verificar_datos():
    """Revisa que los archivos del dataset existan antes de procesarlos."""
    faltantes = [str(r) for r in (RUTA_NOMBRES, RUTA_GRAFO) if not r.exists()]
    if faltantes:
        raise FileNotFoundError(
            "No se encontraron los archivos del dataset:\n  "
            + "\n  ".join(faltantes)
            + "\nEjecuta primero:  bash descargar_datos.sh"
        )


# --------------------------------------------------------------------------
# Parseo de líneas (funciones puras, se usan dentro de transformaciones)
# --------------------------------------------------------------------------
def parsear_linea_nombre(linea):
    """
    Convierte una línea de Marvel+Names en (id, nombre).
    Ejemplo: '5306 "SPIDER-MAN/PETER PAR"' -> (5306, 'SPIDER-MAN/PETER PAR')
    Devuelve una lista (vacía si la línea no es válida) para usarse con flatMap.
    """
    partes = linea.strip().split(" ", 1)
    if len(partes) < 2 or not partes[0].isdigit():
        return []
    id_heroe = int(partes[0])
    nombre = partes[1].strip().strip('"').strip()
    return [(id_heroe, nombre)]


def separar_ids(linea):
    """Separa una línea de Marvel+Graph en la lista de IDs (como enteros)."""
    return [int(token) for token in linea.split() if token.isdigit()]


# --------------------------------------------------------------------------
# Carga de datos
# --------------------------------------------------------------------------
def cargar_nombres(spark):
    """Carga Marvel+Names como DataFrame con columnas (id, nombre)."""
    verificar_datos()
    lineas = spark.sparkContext.textFile(str(RUTA_NOMBRES))
    rdd_nombres = lineas.flatMap(parsear_linea_nombre)
    return spark.createDataFrame(rdd_nombres, schema=ESQUEMA_NOMBRES)


def cargar_grafo(spark):
    """Carga Marvel+Graph como RDD de líneas de texto (sin estructura)."""
    verificar_datos()
    return spark.sparkContext.textFile(str(RUTA_GRAFO))


def contar_apariciones(spark):
    """
    Cuenta cuántas veces aparece cada ID en Marvel+Graph
    (como protagonista o como acompañante).

        flatMap     -> separa cada línea en IDs individuales
        map         -> crea pares (ID, 1)
        reduceByKey -> suma las apariciones por ID

    Devuelve un RDD de pares (id, count).
    """
    lineas_grafo = cargar_grafo(spark)
    ids = lineas_grafo.flatMap(separar_ids)
    pares_id_uno = ids.map(lambda id_heroe: (id_heroe, 1))
    return pares_id_uno.reduceByKey(lambda a, b: a + b)
