#!/usr/bin/env bash
# SUMO ağını OpenStreetMap verisinden üretir.
# Kullanım:
#   ./sumo/network/build_net.sh             -> mevcut map.osm ile ağı üretir
#   ./sumo/network/build_net.sh --download  -> OSM verisini yeniden indirip üretir
set -euo pipefail
cd "$(dirname "$0")"
: "${SUMO_HOME:?SUMO_HOME tanımlı değil}"

# Alan (güney,batı,kuzey,doğu): İzmit, Baç Kavşağı – Gazanfer Bilge Blv – Cumhuriyet Blv
BBOX="40.7635,29.9350,40.7700,29.9450"

if [[ "${1:-}" == "--download" || ! -f map.osm ]]; then
  echo "OSM verisi indiriliyor..."
  curl -sf --max-time 120 -A "akillikavsak-build" \
    --data-urlencode "data=[out:xml][timeout:120];(way[\"highway\"](${BBOX});>;);out meta;" \
    https://overpass-api.de/api/interpreter -o map.osm
fi

# join.nod.xml: bölünmüş yolların kesiştiği J1 (Baç Kavşağı) ve J2'nin OSM düğümlerini
# tek kavşak düğümünde birleştirir. Ayrı düğüm bırakılırsa aradaki 0,1–2 m'lik
# bağlantılarda sola dönen araçlar sıkışıp kavşağı kilitler.
# --tls.set 1295374310: OSM'de ışığı yaklaşım yolunda işaretli olan J3'ü ışıklı yapar.
netconvert --osm-files map.osm --node-files join.nod.xml \
  --type-files "$SUMO_HOME/data/typemap/osmNetconvert.typ.xml" \
  --keep-edges.by-vclass passenger \
  --remove-edges.by-type highway.service,highway.track,highway.path,highway.footway,highway.steps,highway.cycleway,highway.pedestrian \
  --geometry.remove --ramps.guess --roundabouts.guess --junctions.join \
  --tls.guess-signals --tls.discard-simple --tls.set 1295374310 \
  --tls.join --tls.join-dist 30 \
  --output.street-names \
  --no-warnings \
  -o net.net.xml

echo "Tamam: $(pwd)/net.net.xml ($(grep -c '<tlLogic' net.net.xml) ışıklı kavşak)"