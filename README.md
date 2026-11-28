## Setup

Install with [mise](https://mise.jdx.dev/) on Linux x86-64 or ARM64:

```sh
mise use --global github:dfontana/arrus@latest
```

Release binaries are built on Ubuntu 24.04 and require a compatible glibc and
OpenSSL 3 runtime. ARM64 requires a release that includes the ARM64 archive.
To build from source instead, run `cargo install --locked --path .`.

### systemd user service

Copy `arrus.service` to `~/.config/systemd/user/`. Its default `ExecStart`
points to `%h/.cargo/bin/arrus` (the default Cargo install path). For a mise
install, create a stable symlink to the actual binary so systemd does not need
mise activation or shell startup files:

```sh
mkdir -p "$HOME/.local/bin"
install_dir=$(mise where github:dfontana/arrus@latest) &&
  test -x "$install_dir/arrus" &&
  ln -sfn "$install_dir/arrus" "$HOME/.local/bin/arrus"
```

Make sure `~/.local/bin/arrus` is free or already a symlink you manage before
running this. Add a user override with `systemctl --user edit arrus.service`:

```ini
[Service]
ExecStart=
ExecStart=%h/.local/bin/arrus
```

Run `systemctl --user daemon-reload` and `systemctl --user enable arrus.service`.
After upgrading with `mise upgrade github:dfontana/arrus`, refresh the symlink
using the same commands and restart the service if it is running
(`systemctl --user restart arrus.service`).

### Config
All done via ENV at the moment:
- `ARRUS_DB_BASE_URL`: Points to the discord API, shouldn't need to change from default
- `ARRUS_DB_ENDPOINT`: Points to endpoint on discord API, also shouldn't need to change
- `ARRUS_DB_USER_AGENT`: User agent when making requests to discord (Again, not needed to change)
- `ARRUS_DB_TIMEOUT`: Duration in seconds to wait for http request
- `ARRUS_DB_MAX_RETRIES`: How many times to retry a request to discord before giving up (in one refresh loop)
- `ARRUS_DB_UPDATE_INTERVAL`: How often to check the discord api for updates to the game database. This is cached on your system during boot and only updated after the etag indicates a difference. Suggested to set this to something high. Refresh is checked on first start and every `UPDATE_INTERVAL` there-after.
- `ARRUS_DB_FOLDER`: Directory where the cached game database file is stored. Must exist and be writable by the application. If not set, falls back to the system temporary directory.
- `ARRUS_BRIDGE_PORT`: Port to run the bridge on, changing from default will likely not work for Vesktop
- `ARRUS_LOG_LEVEL`: Detail to log at, default is `INFO`.

## Releases

Pull requests and manual runs build, test, and upload both workflow artifacts
without publishing a release. Tag pushes build with the same read-only
permissions. To publish, the owner of `dfontana/arrus` pushes a new lightweight
`vMAJOR.MINOR.PATCH` tag on a reviewed `master` commit. The tag version must
match `Cargo.toml`; update and commit `Cargo.lock` as needed before tagging.
Restrict tag creation to maintainers and prevent updates or deletions: the
publisher checks the tag's commit before creating and before publishing the
draft, but those checks are not atomic with the release API writes.

The publisher verifies that the current run produced exactly these archives,
each containing `arrus` at its root:

- `arrus-x86_64-unknown-linux-gnu.tar.gz`
- `arrus-aarch64-unknown-linux-gnu.tar.gz`

It creates a draft against the existing tag, uploads both archives, and
publishes only after verifying that both assets are present and complete. It
will not overwrite assets or reuse an existing release, even a draft.

If publication fails after draft creation, inspect the run and draft first.
Keep the draft unpublished. If it's an incomplete draft from the failed run,
fix the underlying issue if possible without changing the tagged commit,
delete **only** that draft (leave the tag intact), and rerun the original tag
workflow. If the tagged source needs changes, cut a new version instead of
moving the tag. If the release was already published, do not delete it to retry.
