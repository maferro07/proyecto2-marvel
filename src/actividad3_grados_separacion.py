"""
Actividad 3: Grados de Separación (BFS distribuido con RDDs)
------------------------------------------------------------
¿Qué tan lejos está Spider-Man de Iron Man?

Cada nodo del grafo se representa como:
    (id, (vecinos, distancia, estado, padre))

Estados:
    NO_VISITADO -> todavía no lo alcanzamos (distancia = infinito)
    FRONTERA    -> lo acabamos de alcanzar; en la siguiente vuelta se exploran
                   sus conexiones (son los "VISITADO en esta vuelta" del enunciado)
    VISITADO    -> ya se exploraron sus conexiones

Algoritmo:
  1. El héroe inicial empieza con distancia 0 y estado FRONTERA.
  2. Todos los demás empiezan con distancia infinito y estado NO_VISITADO.
  3. Iteración: cada nodo FRONTERA emite a sus vecinos un mensaje con
     distancia actual + 1 y padre = él mismo; luego pasa a VISITADO.
     reduceByKey combina los mensajes con los nodos originales.
  4. Se repite hasta encontrar al objetivo (o hasta que no queden nodos por explorar).

Ejecutar desde la raíz del proyecto:
    python3 src/actividad3_grados_separacion.py
    python3 src/actividad3_grados_separacion.py --origen 5306 --destino "IRON MAN/TONY STARK"
"""

import argparse

import pyspark.sql.functions as func

from utils import cargar_grafo, cargar_nombres, crear_sesion, separar_ids

INFINITO = float("inf")
NO_VISITADO = "NO_VISITADO"
FRONTERA = "FRONTERA"
VISITADO = "VISITADO"

# Prioridad de estados al combinar: el más avanzado gana
PRIORIDAD_ESTADO = {NO_VISITADO: 0, FRONTERA: 1, VISITADO: 2}

MAX_ITERACIONES = 20


# --------------------------------------------------------------------------
# Construcción del grafo
# --------------------------------------------------------------------------
def generar_aristas(linea):
    """
    Cada línea de Marvel+Graph es un cómic: el primer ID es el protagonista y
    los demás aparecen con él. Se crean aristas en ambos sentidos (grafo no dirigido).
    """
    ids = separar_ids(linea)
    if len(ids) < 2:
        return []
    protagonista, acompanantes = ids[0], ids[1:]
    aristas = []
    for otro in acompanantes:
        if otro != protagonista:
            aristas.append((protagonista, otro))
            aristas.append((otro, protagonista))
    return aristas


def construir_nodos_iniciales(lineas_grafo, id_origen):
    """Crea el RDD de nodos (id, (vecinos, distancia, estado, padre))."""
    adyacencia = (
        lineas_grafo.flatMap(generar_aristas)
        .distinct()
        .groupByKey()
        .mapValues(list)
    )

    def inicializar(par):
        id_heroe, vecinos = par
        if id_heroe == id_origen:
            return (id_heroe, (vecinos, 0, FRONTERA, None))
        return (id_heroe, (vecinos, INFINITO, NO_VISITADO, None))

    return adyacencia.map(inicializar)


# --------------------------------------------------------------------------
# Pasos del BFS (funciones puras, se ejecutan en los workers)
# --------------------------------------------------------------------------
def expandir_nodo(nodo):
    """
    Si el nodo está en la FRONTERA, emite un mensaje a cada vecino con
    distancia + 1 y lo marca como VISITADO. Siempre re-emite el propio nodo
    para no perder su lista de vecinos.
    """
    id_heroe, (vecinos, distancia, estado, padre) = nodo
    resultado = []

    if estado == FRONTERA:
        for vecino in vecinos:
            resultado.append((vecino, ([], distancia + 1, FRONTERA, id_heroe)))
        estado = VISITADO

    resultado.append((id_heroe, (vecinos, distancia, estado, padre)))
    return resultado


def combinar_nodos(dato_a, dato_b):
    """
    Combina dos registros del mismo nodo (usado por reduceByKey):
      - conserva la lista de vecinos que no esté vacía
      - conserva la distancia mínima (y el padre de esa distancia)
      - conserva el estado más avanzado
    """
    vecinos_a, distancia_a, estado_a, padre_a = dato_a
    vecinos_b, distancia_b, estado_b, padre_b = dato_b

    vecinos = vecinos_a if vecinos_a else vecinos_b

    if distancia_a <= distancia_b:
        distancia, padre = distancia_a, padre_a
    else:
        distancia, padre = distancia_b, padre_b

    if PRIORIDAD_ESTADO[estado_a] >= PRIORIDAD_ESTADO[estado_b]:
        estado = estado_a
    else:
        estado = estado_b

    return (vecinos, distancia, estado, padre)


def bfs(nodos, id_destino, max_iteraciones=MAX_ITERACIONES):
    """
    Ejecuta el BFS iterativo. Devuelve (distancia, nodos_finales).
    distancia es None si el destino no es alcanzable.
    """
    nodos = nodos.cache()

    for iteracion in range(1, max_iteraciones + 1):
        nuevos_nodos = nodos.flatMap(expandir_nodo).reduceByKey(combinar_nodos).cache()

        # ¿Ya alcanzamos al destino?
        datos_destino = nuevos_nodos.filter(lambda n: n[0] == id_destino).map(lambda n: n[1]).collect()
        alcanzados = nuevos_nodos.filter(lambda n: n[1][1] != INFINITO).count()
        print(f"  Iteración {iteracion}: {alcanzados} héroes alcanzados")

        nodos.unpersist()
        nodos = nuevos_nodos

        if datos_destino and datos_destino[0][1] != INFINITO:
            return int(datos_destino[0][1]), nodos

        # ¿Quedan nodos por explorar?
        if nodos.filter(lambda n: n[1][2] == FRONTERA).isEmpty():
            break

    return None, nodos


def reconstruir_camino(nodos, id_origen, id_destino):
    """Sigue los 'padres' desde el destino hasta el origen."""
    padres = (
        nodos.filter(lambda n: n[1][1] != INFINITO)
        .map(lambda n: (n[0], n[1][3]))
        .collectAsMap()
    )
    camino = [id_destino]
    actual = id_destino
    while actual != id_origen and padres.get(actual) is not None:
        actual = padres[actual]
        camino.append(actual)
    return list(reversed(camino))


# --------------------------------------------------------------------------
# Búsqueda de héroes por ID o por nombre
# --------------------------------------------------------------------------
def resolver_heroe(nombres_df, texto):
    """Acepta un ID numérico o un nombre (exacto o parcial) y devuelve (id, nombre)."""
    texto = texto.strip()
    if texto.isdigit():
        fila = nombres_df.filter(func.col("id") == int(texto)).first()
        if fila is None:
            raise ValueError(f"No existe un héroe con ID {texto}")
        return fila["id"], fila["nombre"]

    nombre_mayus = func.upper(func.trim(func.col("nombre")))
    exacto = nombres_df.filter(nombre_mayus == texto.upper()).orderBy("id").first()
    if exacto:
        return exacto["id"], exacto["nombre"]

    parciales = nombres_df.filter(nombre_mayus.contains(texto.upper())).orderBy("id").collect()
    if not parciales:
        raise ValueError(f"No se encontró ningún héroe con el nombre '{texto}'")
    if len(parciales) > 1:
        opciones = ", ".join(f"{f['nombre']} ({f['id']})" for f in parciales[:5])
        print(f"  Varias coincidencias para '{texto}': {opciones}. Se usa la primera.")
    return parciales[0]["id"], parciales[0]["nombre"]


def main():
    parser = argparse.ArgumentParser(description="Grados de separación entre héroes de Marvel")
    parser.add_argument("--origen", default="5306", help="ID o nombre del héroe inicial")
    parser.add_argument("--destino", default="IRON MAN/TONY STARK",
                        help="ID o nombre del héroe objetivo")
    args = parser.parse_args()

    spark = crear_sesion("Marvel-Actividad3-GradosSeparacion")
    nombres_df = cargar_nombres(spark).cache()

    id_origen, nombre_origen = resolver_heroe(nombres_df, args.origen)
    id_destino, nombre_destino = resolver_heroe(nombres_df, args.destino)

    print("\n" + "=" * 60)
    print("  ACTIVIDAD 3 - GRADOS DE SEPARACIÓN (BFS)")
    print("=" * 60)
    print(f"  Origen : {nombre_origen} (ID {id_origen})")
    print(f"  Destino: {nombre_destino} (ID {id_destino})\n")

    nodos = construir_nodos_iniciales(cargar_grafo(spark), id_origen)
    distancia, nodos_finales = bfs(nodos, id_destino)

    print("\n" + "-" * 60)
    if distancia is None:
        print(f"  {nombre_destino} no es alcanzable desde {nombre_origen}.")
    else:
        camino_ids = reconstruir_camino(nodos_finales, id_origen, id_destino)
        nombres_camino = dict(
            nombres_df.filter(func.col("id").isin(camino_ids))
            .rdd.map(lambda f: (f["id"], f["nombre"]))
            .collect()
        )
        print(f"  Grados de separación: {distancia}")
        print("  Camino encontrado:")
        print("    " + "  ->  ".join(nombres_camino.get(i, str(i)) for i in camino_ids))
    print("-" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
