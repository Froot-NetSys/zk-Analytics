# Build-and-run image for zk-Analytics: host Rust, the pinned RISC Zero
# toolchain, the FoundationDB client, and release builds of every binary the
# evaluation targets use. It runs the single-machine checks (Step 1, Figure 6,
# Figure 7, §7.2, native baselines) with no other setup:
#
#   docker build -t zk-analytics .
#   docker run --rm -it -v "$PWD/results:/zk-Analytics/results" zk-analytics \
#     make eval-zkvm-dev-mode
#
# Kafka and FoundationDB servers are not inside the image; see
# docs/ARTIFACT-EVALUATION.md ("Docker image") for the single-machine pipeline.
FROM ubuntu:24.04

ARG DEBIAN_FRONTEND=noninteractive
ARG HOST_RUST_VERSION=1.98.1
ARG RISC0_R0VM_VERSION=3.0.5
ARG RISC0_RUST_VERSION=1.97.0
ARG RISC0_CPP_VERSION=2024.1.5
ARG FDB_VERSION=7.1.61

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential clang libclang-dev cmake pkg-config libssl-dev \
      libcurl4-openssl-dev libsasl2-dev libzstd-dev liblz4-dev zlib1g-dev \
      protobuf-compiler ca-certificates curl wget git jq lsof net-tools time adduser \
      python3 python3-matplotlib \
    && rm -rf /var/lib/apt/lists/*

RUN wget -q "https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}/foundationdb-clients_${FDB_VERSION}-1_amd64.deb" \
      -O /tmp/fdb.deb \
    && dpkg -i /tmp/fdb.deb && rm /tmp/fdb.deb

ENV CARGO_HOME=/opt/cargo RUSTUP_HOME=/opt/rustup RISC0_HOME=/opt/risc0
ENV PATH=/opt/risc0/bin:/opt/cargo/bin:$PATH \
    LIBCLANG_PATH=/usr/lib/llvm-18/lib

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
      | sh -s -- -y --profile minimal --default-toolchain "${HOST_RUST_VERSION}" -c rustfmt -c clippy

# The installer always writes rzup to $HOME/.risc0/bin; move it under RISC0_HOME.
RUN curl -L https://risczero.com/install | bash \
    && mkdir -p "${RISC0_HOME}/bin" \
    && mv "${HOME}/.risc0/bin/rzup" "${RISC0_HOME}/bin/rzup"
RUN rzup --version \
    && rzup install r0vm "${RISC0_R0VM_VERSION}" \
    && rzup install cargo-risczero "${RISC0_R0VM_VERSION}" \
    && rzup install rust "${RISC0_RUST_VERSION}" \
    && rzup install cpp "${RISC0_CPP_VERSION}" \
    && rzup show && r0vm --version

WORKDIR /zk-Analytics
COPY . .
# The standalone benchmarks rebuild their own feature set on first use; this
# warms the cache so that rebuild is incremental. The pipeline build is last so
# target/release holds the Kafka/FDB binaries the pipeline targets expect.
RUN mkdir -p target/tmp results plots \
    && cargo build --release -p aggregator --bin aggregator \
    && cargo build --release -p querier-host --bin bench_queries \
    && cargo build --release -p native-baseline \
    && cargo build --release -p data_source --features kafka \
    && cargo build --release -p aggregator --features "kafka fdb" \
    && cargo build --release -p querier --features fdb

CMD ["bash"]
