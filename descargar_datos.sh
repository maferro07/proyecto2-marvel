#!/usr/bin/env bash
# Descarga el dataset de Marvel en DATOS/superhero (ruta relativa al proyecto).
set -e

cd "$(dirname "$0")"
mkdir -p DATOS/superhero

URL_BASE="https://raw.githubusercontent.com/josepgarcia/datos/main/superhero"

for ARCHIVO in Names Graph; do
    DESTINO="DATOS/superhero/Marvel+${ARCHIVO}"
    if [ -f "$DESTINO" ]; then
        echo "Ya existe: $DESTINO"
    else
        wget "${URL_BASE}/Marvel%2B${ARCHIVO}" -O "$DESTINO"
    fi
done

echo "Archivos listos:"
wc -l DATOS/superhero/Marvel+Names DATOS/superhero/Marvel+Graph
