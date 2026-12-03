FROM postgres:17
ARG WALG_VERSION=v3.0.10
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates jq \
    && case "${TARGETARCH:-$(dpkg --print-architecture)}" in \
         amd64) A=amd64 ;; arm64) A=aarch64 ;; *) echo "unsupported arch" >&2; exit 1 ;; \
       esac \
    && curl -fsSL -o /usr/local/bin/wal-g \
       "https://github.com/wal-g/wal-g/releases/download/${WALG_VERSION}/wal-g-pg-22.04-${A}" \
    && chmod 0755 /usr/local/bin/wal-g \
    && wal-g --version \
    && apt-get purge -y curl && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
COPY entrypoint.sh /usr/local/bin/minirds-entrypoint.sh
RUN chmod 0755 /usr/local/bin/minirds-entrypoint.sh
ENV AWS_REGION=us-east-1 \
    AWS_S3_FORCE_PATH_STYLE=true
ENTRYPOINT ["/usr/local/bin/minirds-entrypoint.sh"]
CMD ["postgres"]
