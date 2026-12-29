# The lab

A Virtax cluster on a computer of your own, in a virtual machine that leaves the computer as it was. It is what every
figure in this repository was measured on.

The machine boots the computer's own kernel and uses its own `/usr`, read only, under a layer in memory. There is no disk
image to fetch, and nothing it does is written to the computer but its logs. Virtax is installed in it by Virtax's own
installer, from the released files. Its disks and its pool are in compressed memory.

It needs an x86-64 computer with Ubuntu 26.04 or later, KVM with nested virtualization
(`cat /sys/module/kvm_intel/parameters/nested` says `Y`), the running kernel's headers, 8 GB of free memory and 260 MB of
disk.

```sh
make build            # needs Go 1.27
lab/vm/fetch          # QEMU, virtiofsd and Virtax 0.1.26 into ~/scratch/planarian-lab; installs nothing
lab/vm/all            # boots it, installs Virtax, puts planarian's agent in: about a minute
lab/vm/ssh            # a shell in it; `. /lab/env` there, and vx and planarian work
lab/vm/down           # gone
```

## Replay the demo

From the host, after `lab/vm/all`, run these commands from the repository root.

```sh
lab/vm/ssh 'bash /lab/demo prepare'
lab/vm/ssh -L 127.0.0.1:4714:127.0.0.1:4712 '. /lab/env; planarian watch'
```

Open [the watch page](http://127.0.0.1:4714) on the host. Click **Split the busiest shard**.
Stop watch with Ctrl+C. Prepare a fresh shard before each independent experiment.

```sh
for scene in split kill plan; do
    lab/vm/ssh "bash /lab/demo prepare $scene"
    lab/vm/ssh -t "bash /lab/demo $scene"
done
lab/vm/down
```

For `plan`, start with one processor and leave room for a second. The planner tests an extra processor on a fork,
so a shard already at its CPU ceiling cannot run that comparison. When creating a shard manually, set
`-most-cpus` at least one higher than `-cpus`.

## Experiments

| In the lab | What it does |
| --- | --- |
| `bash /lab/ours 200000 200 24 100 512` | one split of 200,000 keys of 200 bytes, 24 judged clients at 100 requests a second each, 512 MiB |
| `bash /lab/native atomic 200000 200 24 100 512` | the same move by Valkey's own atomic slot migration |
| `bash /lab/native keys 200000 200 24 100 512` | the same by `valkey-cli --cluster reshard` |
| `bash /lab/bench 3` | all of it in turns, until there are three runs of each in which the host was quiet |
| `bash /lab/capacity 64 4` | how much one shard does behind the agent, and without it |
| `bash /lab/chaos 10` | splits in which an agent or the operator's program is killed, or somebody else captures the shard |
| `bash /lab/libraries 10` | programs with four common client libraries, while the shard is split twice |
| `bash /lab/short` | a split for which the worker has too little memory |
| `bash /lab/server-ends` | the Valkey server of a shard ends and is started again, and then the shard is split |
| `bash /lab/demo split` | the scenes of the film |

For a separate build machine, set `LAB_HOST` to the SSH destination of your lab host. With the VM running,
`lab/push agent` builds everything and sends it to the lab. `lab/push clients` sends the
client libraries too, which `lab/libraries` needs. `lab/table` makes the README's table out of the benchmark's lines, and
`lab/chart` draws its picture.

`NODES=2 lab/vm/all` makes two such machines with one shared pool. There, `bash /lab/two-workers 3` splits a shard onto the
other worker, and then has Virtax move the new half back while it serves.

The VM uses the default QEMU user network. In two-worker mode the guests also share an isolated virtual link.
All forwarded ports bind to the host loopback address.

The machines in the lab are machines in a machine. Every page that is touched for the first time after a capture costs
two levels of page faults, so the pauses here are longer than on a server of your own.
