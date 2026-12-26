FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/shelfgate /shelfgate && \
    # The licences of the crates linked into the binary ask to be passed on with it.
    cd /usr/local/cargo/registry/src/*/ && mkdir /licenses && \
    find . -maxdepth 2 -type f \( -iname 'licen[sc]e*' -o -iname 'copying*' -o -iname 'notice*' \) \
        -exec cp --parents {} /licenses \;

FROM gcr.io/distroless/cc-debian13
COPY --from=build /shelfgate /usr/local/bin/shelfgate
COPY LICENSE NOTICE /
COPY --from=build /licenses /licenses
ENV SHELFGATE_DATA_DIR=/data
VOLUME /data
EXPOSE 9000 9001 9002
HEALTHCHECK --interval=30s --timeout=6s --start-period=10s CMD ["shelfgate", "healthcheck"]
ENTRYPOINT ["shelfgate"]
