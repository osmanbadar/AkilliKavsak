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

# 1. aşama: OSM -> SUMO ağı. J1 (Baç Kavşağı) ve J3 düğümleri elle ışıklı yapılır.
netconvert --osm-files map.osm \
  --type-files "$SUMO_HOME/data/typemap/osmNetconvert.typ.xml" \
  --keep-edges.by-vclass passenger \
  --remove-edges.by-type highway.service,highway.track,highway.path,highway.footway,highway.steps,highway.cycleway,highway.pedestrian \
  --geometry.remove --ramps.guess --roundabouts.guess --junctions.join \
  --tls.guess-signals --tls.discard-simple \
  --tls.set 1369372656,1369372614,1369372642,1369372678,1295374310 \
  --tls.join --tls.join-dist 30 \
  --output.street-names \
  --no-warnings \
  -o net_stage1.net.xml

# 2. aşama: J2'nin (Atatürk–Cumhuriyet–Gazanfer Bilge) birleşen düğümleri ışıklı yapılır.
netconvert -s net_stage1.net.xml \
  --tls.set cluster_2363062636_5661714310_6520959031_9449574131,9449574130,2363062624 \
  --tls.join --tls.join-dist 30 \
  --no-warnings \
  -o net.net.xml

rm -f net_stage1.net.xml
echo "Tamam: $(pwd)/net.net.xml ($(grep -c '<tlLogic' net.net.xml) ışıklı kavşak)"