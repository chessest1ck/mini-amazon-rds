# mini-amazon-rds

## Getting started

```sh
docker network create minirds            # once
docker build -t minirds/postgres:17 deploy/postgres
scripts/smoke_replication.sh             # prints SMOKE OK
docker compose -f deploy/docker-compose.yml up -d etcd1 etcd2 etcd3 minio minio-init
docker exec etcd1 etcdctl endpoint health --cluster
```
