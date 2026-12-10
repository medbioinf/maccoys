FROM rust:1.100 AS build-stage

WORKDIR /usr/src/maccoys
COPY . .

RUN apt update -y && apt install -y cmake
RUN cargo build -r --package maccoys



FROM debian:trixie-slim

COPY --from=build-stage /etc/ssl/certs /etc/ssl/certs
COPY --from=build-stage /usr/src/maccoys/target/release/maccoys /usr/bin/maccoys

ENTRYPOINT [ "/usr/bin/maccoys" ]
