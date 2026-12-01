# mini-amazon-rds

## Prerequisites

- **Docker** with the `docker compose` plugin. Everything in `deploy/` runs in containers.
- **Rust 1.98 or newer**, only if you build with `cargo` on your own machine.
- **protoc** (protobuf compiler), only if you build with `cargo` on your own machine.
  `etcd-client` compiles its protobuf code with `protoc` during `cargo build`, and the
  build fails without it.
  - macOS: `brew install protobuf`
  - Debian or Ubuntu: `sudo apt install protobuf-compiler libprotobuf-dev`

  The Docker images in `deploy/` install these for you, so you only need them locally.

Check that the tools are there before you start:

```sh
docker compose version && protoc --version && cargo --version
```

## Getting started

Prerequisite: `protoc` is required to build (`brew install protobuf` on macOS, `apt install protobuf-compiler` on Debian/Ubuntu).

```sh
docker network create minirds            # once
docker build -t minirds/postgres:17 deploy/postgres
scripts/smoke_replication.sh             # prints SMOKE OK
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3 minio minio-init
docker exec etcd1 etcdctl endpoint health --cluster
```
