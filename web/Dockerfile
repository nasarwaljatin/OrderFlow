# Live web demo: orderflow_server + the WebSocket bridge + the page, in one image.
#
#   docker build -f web/Dockerfile -t orderflow-web .
#   docker run --rm -p 8080:8080 orderflow-web      -> http://localhost:8080
#
# The full test suite runs in the main Dockerfile and in CI; this image only
# builds the server, so it stays quick to build on a free hosting plan.

# ---------- Stage 1: build orderflow_server ----------
FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY include include
COPY src src
COPY gateway gateway
COPY tools tools
RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
          -DORDERFLOW_BUILD_TESTS=OFF -DORDERFLOW_BUILD_BENCH=OFF \
    && cmake --build build --target orderflow_server -j"$(nproc)"

# ---------- Stage 2: runtime ----------
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-aiohttp \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home orderflow
COPY --from=build /src/build/orderflow_server /usr/local/bin/
COPY web/bridge.py web/smoke_test.py /app/
COPY web/static /app/static
USER orderflow
WORKDIR /home/orderflow
ENV PORT=8080 PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python3", "/app/bridge.py"]
