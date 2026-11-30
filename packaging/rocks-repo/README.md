# zmq in tarantool-contrib/rocks-repo

`zmq/` is the draft of the package directory of zmq in
[rocks-repo](https://github.com/tarantool-contrib/rocks-repo): copy it
there in a pull request. Nothing here is submitted by this repository.

## Before it can be published

**rocks-repo's tt is too old for this manifest.** The publish workflow packs
the package with the tt of the commit `.github/actions/setup-tt/action.yml`
of rocks-repo names, `f54550960` (2026-11-11) at the time of writing, not
with the `TT_REF` of our CI. That tt does not read `app.manifest.toml`:

```text
$ tt package pack --format rock      # tt at f54550960
   ⨯ parsing app.manifest.toml: parsing manifest: toml: cannot store inline table in Go type string
```

`output = [{ path = ..., to = "link" }]` of the component `libzmq` is a
table, where that tt takes strings alone. The manifest cannot do without
it: `link`, which the module links libzmq and libsodium by, takes what
`to = "link"` sends, and `pkg_config` and `cflags`, of the manifest of
1.0.0 before libzmq was vendored, are unknown to that tt as well
(`components.native.build.pkg_config: unknown field`).

The first tt that packs it is
[`ff9d7cf50`](https://github.com/tarantool/tt/commit/ff9d7cf50) (2026-11-16,
"link libraries another component built (Dirs.Link / to = "link")"),
which adds `link` and `to = "link"`; `pkg_config`, `cflags` and `ldflags` of
`c` and `lua-c` and the check of `static = true` came before it. A tt built
at that commit (`CGO_ENABLED=0 go build ./cli`, as setup-tt builds it)
packs the binary rock, whose module needs the C library alone and exports
`luaopen_zmq_lib` alone, as the one of our CI's tt (`57f0307dc`) does.

So the pull request to rocks-repo raises the `ref` of its setup-tt to
`ff9d7cf50` or later (`57f0307dc`, the tt of our CI, is the one tested
most), first or with the package.

## The version

`releases.json` names 1.0.0 at the tag `v1.0.0`, which is to be made on a
commit with the vendored libzmq and libsodium (the default product of
`app.manifest.toml`, the submodules `vendor/libzmq` and `vendor/libsodium`):
the build checks the tag out with its submodules, and the version tt names
the package by is that of `VERSION` there, 1.0.0.

## The targets

Linux builds run in Ubuntu 22.04 (`targets.json`), so that the module
needs glibc 2.34 at most, the minimum README declares; `setup.sh`
installs there what the build and the job need (CMake, the compilers,
git, Python 3.11 as `python3`, jq, unzip). macOS builds on the runner.
