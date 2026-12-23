FROM python:3.11-slim

# Klasör düzeni depodakiyle aynı: bridge.py ağ, plan ve ayar dosyalarını buna göre bulur
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# SUMO'nun ihtiyaç duyduğu sistem kütüphaneleri
RUN apt-get -o Acquire::Retries=5 update \
    && apt-get -o Acquire::Retries=5 install -y --no-install-recommends \
       libx11-6 libxext6 libxrender1 libgl1 libatomic1 libexpat1 \
    && rm -rf /var/lib/apt/lists/*

ENV SUMO_HOME=/usr/local/lib/python3.11/site-packages/sumo
COPY bridge.py services/sumo-bridge/bridge.py

CMD ["python", "-u", "services/sumo-bridge/bridge.py"]