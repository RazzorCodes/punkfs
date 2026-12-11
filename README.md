# punkfs

punkfs is an experimental Linux filesystem that combines directories from
multiple machines into one FUSE mount. Files stay on the node that owns them;
other nodes access them over the network.

## Quick start

You’ll need Rust and Cargo, `protoc`, and FUSE 3 (`/dev/fuse` and `fusermount3`).

```sh
cargo build --locked --release --bin punkfs
mkdir -p ~/punkfs-demo
printf 'hello from punkfs\n' > ~/punkfs-demo/hello.txt
./target/release/punkfs ~/punkfs-demo demo
```

In another terminal, run `cat ~/punkfs-demo/hello.txt`. To unmount, run
`fusermount3 -u ~/punkfs-demo` and stop the foreground process.

## Connect two nodes

On each host, create a local directory you own. Run one command per host,
replacing the example IPs with your LAN addresses:

```sh
# On node A
punkfs ~/shared a --listen 192.168.1.10:10001 b=http://192.168.1.11:10001
# On node B
punkfs ~/shared b --listen 192.168.1.11:10001 a=http://192.168.1.10:10001
```

Use the built binary above if `punkfs` isn’t on your `PATH`. Each host’s
`~/shared` is both its local backing directory and its mount point.
Peer RPC is unauthenticated: run punkfs only on a trusted network.

By default, only the mounting user can access the mount. Use `--allow-other`
to let other local users in, subject to file and directory permissions.
Non-root mounts also need `user_allow_other` in `/etc/fuse.conf`.

## License

[BSD Zero Clause (0BSD)](LICENSE).
