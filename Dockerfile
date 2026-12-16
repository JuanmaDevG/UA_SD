FROM python:3.12-slim
LABEL maintainer="JuanmaDevG"

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    DOCKER_VOLUME=/cache

WORKDIR /app

RUN apt-get update \
 && apt-get install -y --no-install-recommends tini \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /cache

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY WM_Common/ WM_Common/
COPY WM_Central/ WM_Central/
COPY WM_FO/ WM_FO/
COPY WM_WS/ WM_WS/

# CENTRAL: socket server for the station monitors and web panel
EXPOSE 5000 8080
VOLUME /cache

# Pick the module with the command:
#   docker run -p 5000:5000 -p 8080:8080 wm WM_Central/WM_Central.py 5000 <kafka_host>:9092 8080
#   docker run -it wm WM_FO/WM_FO.py <kafka_host>:9092 <op_id> [services_file]
#   docker run -it -p 6001:6001 wm WM_WS/WM_WS_M.py 6001 <central_host>:5000 <ws_id> [<location> <x> <y>]
#   docker run -it wm WM_WS/WM_WS_E.py <kafka_host>:9092 <monitor_host>:6001
# On Railway the web panel listens on $PORT (no third argument needed)
ENTRYPOINT ["/usr/bin/tini", "--", "python3"]
CMD ["WM_Central/WM_Central.py", "here"]
