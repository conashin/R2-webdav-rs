# R2-webdav-rs

A small, self-contained **WebDAV server written in Rust** that stores everything in a
**Cloudflare R2** bucket. It streams data in both directions, so uploading and downloading
**large files** stays memory-bounded regardless of file size.

- WebDAV protocol handled by [`dav-server`](https://crates.io/crates/dav-server)
  (the maintained successor of `webdav-handler-rs`).
- Storage via R2's S3-compatible API, using the AWS SDK (`aws-sdk-s3`).
- **Large downloads**: a single ranged, streamed `GET` per file (supports HTTP `Range`).
- **Large uploads**: S3 **multipart upload** in parts of 8 MiB and up — only one part is
  held in memory at a time. Small files fall back to a single `PutObject`.
- HTTP Basic authentication (single user/password).

## How R2 is mapped to a filesystem

R2 has no directories. A directory is modeled as a zero-byte marker object whose key ends
in `/` (e.g. `photos/`). Listings use `delimiter="/"`, so common prefixes become
sub-directories and objects become files. The bucket root `/` is always a collection.

Some other R2/S3 WebDAV front-ends mark a directory with a zero-byte object *without* the
trailing slash (`photos` next to `photos/…`). Such an object is treated as part of the
directory: it is hidden from listings, `/photos` resolves to the directory, and it is
removed when the directory is deleted or moved.

## Build

```sh
cargo build --release
# binary: target/release/r2-webdav
```

## Configuration (environment variables)

| Variable               | Required | Description                                                        |
| ---------------------- | -------- | ------------------------------------------------------------------ |
| `R2_ACCOUNT_ID`        | *        | Cloudflare account id; used to derive the endpoint URL.            |
| `R2_ENDPOINT`          | *        | Full endpoint, e.g. `https://<acct>.r2.cloudflarestorage.com`. Overrides `R2_ACCOUNT_ID`. |
| `R2_ACCESS_KEY_ID`     | yes      | R2 API token access key id.                                        |
| `R2_SECRET_ACCESS_KEY` | yes      | R2 API token secret access key.                                    |
| `R2_BUCKET`            | yes      | Bucket name.                                                       |
| `WEBDAV_USERNAME`      | yes      | Username clients must present (Basic auth).                        |
| `WEBDAV_PASSWORD`      | yes      | Password clients must present (Basic auth).                        |
| `BIND_ADDR`            | no       | Listen address; default `0.0.0.0:4918`.                            |
| `R2_PUBLIC_BASE_URL`   | no       | Public base URL for the bucket. When set, file `GET`s are answered with a `302` redirect here (see [GET redirects](#get-redirects)). Empty/unset disables it. |
| `MAX_CONNECTIONS`      | no       | Max simultaneous client connections; default `512`. Extra connections wait in the kernel backlog. |
| `IDLE_TIMEOUT_SECS`    | no       | Seconds a connection may wait for a complete request head, including idle keep-alive; default `75`. |
| `RUST_LOG`             | no       | Log filter, e.g. `info`, `r2_webdav=debug`.                        |

\* Provide **either** `R2_ENDPOINT` or `R2_ACCOUNT_ID`.

Create the R2 access key in the Cloudflare dashboard: **R2 → Manage API Tokens →
Create API Token** (Object Read & Write).

## Run

```sh
export R2_ACCOUNT_ID=xxxxxxxxxxxxxxxx
export R2_ACCESS_KEY_ID=...
export R2_SECRET_ACCESS_KEY=...
export R2_BUCKET=my-bucket
export WEBDAV_USERNAME=alice
export WEBDAV_PASSWORD=s3cret
export RUST_LOG=info

./target/release/r2-webdav
# WebDAV server (bucket my-bucket) listening on http://0.0.0.0:4918
```

> Basic auth sends credentials in every request. Run behind TLS (a reverse proxy such as
> Caddy/nginx, or a Cloudflare Tunnel) for anything beyond localhost.

## Docker

A small static (musl) Alpine image is published to GitHub Container Registry by the
`Docker Image` workflow — on every GitHub **release**, and on demand via
**workflow_dispatch**.

```sh
docker run --rm -p 4918:4918 \
  -e R2_ACCOUNT_ID=xxxxxxxxxxxxxxxx \
  -e R2_ACCESS_KEY_ID=... \
  -e R2_SECRET_ACCESS_KEY=... \
  -e R2_BUCKET=my-bucket \
  -e WEBDAV_USERNAME=alice \
  -e WEBDAV_PASSWORD=s3cret \
  ghcr.io/conashin/r2-webdav-rs:latest
```

Build it locally:

```sh
docker build -t r2-webdav .
```

## Usage

### curl

```sh
BASE=http://localhost:4918
AUTH='-u alice:s3cret'

# Upload (large files exercise the multipart path)
curl $AUTH -T ./bigfile.bin $BASE/bigfile.bin

# Download and verify round-trip integrity
curl $AUTH -o out.bin $BASE/bigfile.bin && cmp bigfile.bin out.bin

# Partial / ranged download
curl $AUTH -r 0-1023 $BASE/bigfile.bin -o head.bin

# Make a directory, then list it
curl $AUTH -X MKCOL $BASE/docs/
curl $AUTH -X PROPFIND -H 'Depth: 1' $BASE/

# Delete
curl $AUTH -X DELETE $BASE/bigfile.bin
```

### rclone

```sh
rclone config create r2dav webdav \
  url=http://localhost:4918 vendor=other \
  user=alice pass="$(rclone obscure s3cret)"

rclone copy ./big-folder r2dav:/big-folder --progress
```

### Mounting

- **macOS Finder**: Go → Connect to Server → `http://localhost:4918`
- **Windows Explorer**: Map network drive → `http://localhost:4918`

## GET redirects

By default every download is streamed through this server. If your bucket is
reachable at a public URL — an [R2 public bucket](https://developers.cloudflare.com/r2/buckets/public-buckets/)
`https://pub-<hash>.r2.dev`, or a custom domain — set `R2_PUBLIC_BASE_URL` and
file `GET`s are answered with a `302` redirect to `<base>/<key>` instead. The
client fetches the bytes directly from R2 (and, with a custom domain, through
Cloudflare's CDN), so downloads no longer consume this server's bandwidth or CPU.

```sh
export R2_PUBLIC_BASE_URL=https://files.example.com
# or: export R2_PUBLIC_BASE_URL=https://pub-xxxxxxxx.r2.dev
```

Only `GET` is redirected; `PROPFIND`, `PUT`, `MKCOL`, `DELETE`, etc. are still
served normally. Leaving the variable empty or unset keeps everything streaming
through the server.

> [!WARNING]
> The redirect target is a public URL, so it is **not** protected by this
> server's Basic auth — anyone with the redirected URL can fetch the object.
> Only enable this if the bucket's contents may be served publicly.

## Notes & limitations

- Directory `COPY`/`MOVE` is implemented by copying each object under the prefix. Very large
  single objects are subject to R2's server-side `CopyObject` size limit.
- A directory `MOVE` is not atomic (R2 has no rename). If a copy fails midway the
  partial destination is removed again and the source is left intact; moving a directory
  into itself is refused with `403`.
- Multipart parts are 8 MiB for uploads up to ~78 GiB. Larger uploads use bigger parts so
  they fit R2's 10,000-part limit: sized from `Content-Length` when the client sends it
  (about 105 MiB per part for a 1 TiB file), otherwise doubling every 2,000 parts up to
  128 MiB, which allows ~484 GiB for uploads of unknown length. A part is buffered in
  memory, so very large uploads need correspondingly more RAM per upload.
- On `SIGTERM`/Ctrl-C the server stops accepting, gives in-flight requests 7 s to finish,
  then closes the rest and aborts their multipart uploads before exiting.
- R2 objects can only be replaced whole, so partial writes — `PUT` with `Content-Range`
  and SabreDAV-style `PATCH` (`X-Update-Range`) — are rejected with `501` instead of
  overwriting the object with the fragment.
- A connection that does not deliver a complete request head within `IDLE_TIMEOUT_SECS`
  (default 75 s) is closed. This covers slow request heads and **idle keep-alive
  connections** alike; body streaming is not time-limited. Behind a reverse proxy, keep
  it above the proxy's upstream keep-alive timeout (nginx: 60 s) so the proxy never
  reuses a connection this server is closing.
- A file can only be moved or copied onto a file path: a `Destination` ending in `/`
  is refused with `403`. `COPY`/`MOVE` with the bucket root as `Destination` is always
  refused: overwriting the root would first delete every object in the bucket.
- Locking uses a "fake" lock system (enough for macOS/Windows clients to work); locks are
  not persisted or enforced across processes.
- An interrupted upload aborts its multipart upload to avoid orphaned parts, but configuring
  an R2 **lifecycle rule to abort incomplete multipart uploads** is still recommended.

## License

MIT — see [LICENSE](LICENSE).
