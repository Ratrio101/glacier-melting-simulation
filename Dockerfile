# Пока просто заглушка - подготовка почвы для контейнеризации)))

#FROM ubuntu:24.04
#
#LABEL authors="E.Osipov, I.Zorin, V.Skibchik"
#
#ENV DEBIAN_FRONTEND=noninteractive
#
## GRASS 8.3 + Python + tkinter
#RUN apt-get update && apt-get install -y --no-install-recommends \
#    grass \
#    python3 python3-pip python3-tk \
#    && rm -rf /var/lib/apt/lists/*
#
## Зависимости проекта
#COPY requirements.txt /tmp/
#RUN pip3 install --no-cache-dir --break-system-packages -r /tmp/requirements.txt
#
#WORKDIR /app
#COPY . .
#
## GRASS для системного python3
#ENV GRASS_PYTHON=/usr/bin/python3
#
#CMD ["python3", "glacier_gui.py"]