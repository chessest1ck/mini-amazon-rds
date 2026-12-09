# minirds CLI

Command-line client for the controller API. The controller URL comes from `--api` or
`MINIRDS_API` (default `http://localhost:8080`).

```
minirds create <name> [--replicas N] [--sync]   # N standbys, default 2; async unless --sync
minirds list
minirds get <name>                              # alias: status
minirds delete <name>
minirds backup <name>                           # request an immediate backup
minirds backups <name>                          # list backups, oldest first
minirds restore <new-name> --from <cluster> [--at <RFC3339>] [--replicas N] [--sync]
                                                # new cluster from backups; --at default: latest
```

Errors go to stderr as `error: ...` with exit code 1.
