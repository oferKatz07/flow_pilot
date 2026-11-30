
ARG UBUNTU_VERSION=26.04

FROM ubuntu:${UBUNTU_VERSION} AS build

ARG DEBIAN_FRONTEND=noninteractive
ARG JSON_SCHEMA_VALIDATOR_REF=2.3.0
ARG BUILD_JOBS=2

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        git \
        libboost-dev \
        libboost-system-dev \
        libfmt-dev \
        libgtest-dev \
        libspdlog-dev \
        libsqlite3-dev \
        nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*

# Link the validator statically so the runtime needs no separately packaged
# JSON schema validator shared library.
RUN git clone --depth 1 --branch "${JSON_SCHEMA_VALIDATOR_REF}" \
        https://github.com/pboettch/json-schema-validator.git /tmp/json-schema-validator \
    && cmake -S /tmp/json-schema-validator -B /tmp/json-schema-validator/build \
        -DCMAKE_BUILD_TYPE=Release \
        -DBUILD_SHARED_LIBS=OFF \
        -DJSON_VALIDATOR_BUILD_TESTS=OFF \
        -DJSON_VALIDATOR_BUILD_EXAMPLES=OFF \
    && cmake --build /tmp/json-schema-validator/build --parallel "${BUILD_JOBS}" \
    && cmake --install /tmp/json-schema-validator/build \
    && rm -rf /tmp/json-schema-validator

WORKDIR /src
COPY CMakeLists.txt ./
COPY include ./include
COPY schema ./schema
COPY src ./src
COPY tests ./tests

RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --target flow_pilot --parallel "${BUILD_JOBS}"

FROM ubuntu:${UBUNTU_VERSION} AS runtime

ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        libfmt-dev \
        libgcc-s1 \
        libspdlog-dev \
        libsqlite3-0 \
        libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
# LoggerConfig uses ../logs relative to /app; route it to the mounted log folder.
RUN mkdir -p db logs && ln -s /app/logs /logs

COPY --from=build /src/build/flow_pilot /app/flow_pilot
COPY schema ./schema

EXPOSE 8080
VOLUME ["/app/db", "/app/logs"]

ENTRYPOINT ["/app/flow_pilot"]
CMD ["--redis-host", "flowpilot-redis", "--redis-port", "6379"]
