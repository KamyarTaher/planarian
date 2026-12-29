# What is not ours

| What | Where | License |
| --- | --- | --- |
| Virtax's API definitions, unchanged, from commit `8a60f95d` | `proto/virtax`, and the Go code generated from them in `internal/pb` | Apache-2.0, [license](proto/LICENSE) and [notice](proto/NOTICE) from Azin Tech Operating Company B.V. |
| google.golang.org/grpc, google.golang.org/protobuf, golang.org/x/sys and what they need | fetched by Go, versions in `go.mod` | Apache-2.0 and BSD-3-Clause |

planarian runs beside these and contains nothing of them: Virtax, the Valkey server from its official image, and in the
lab QEMU, virtiofsd and BusyBox from Ubuntu's packages.

`lab/clients` is a Go module of its own. It uses go-redis (BSD-2-Clause) and valkey-go (Apache-2.0) to try the shards with
the clients that people use; planarian itself needs neither. `lab/libraries` runs valkey-py and redis-py (both MIT) from
wheels that you put into the lab's `wheels` directory. None of them is copied here.
