# Local HTTPS and HTTP/2

## The six-connection problem

Over plain `http://`, browsers speak HTTP/1.1 and open at most **six connections per origin**, shared across all tabs. Every live shape holds one connection open (a long-poll or an SSE stream). So with seven or more shapes, or the same app in a few tabs, requests start to queue and the page appears to hang.

HTTP/2 solves this by carrying many requests over one connection. `electric-ts` serves HTTP/2 out of the box, both over TLS (`h2`) and in cleartext (`h2c`). But **browsers only use HTTP/2 over `https://`**, so in local development you need a certificate. In production this is usually taken care of already, because the proxy, CDN or platform in front of your app terminates TLS and speaks HTTP/2 to the browser.

Which fix you need depends on what the browser connects to.

## The browser connects to electric-ts directly

This is the case when you use an [auth file](auth.md) and no proxy. Create a locally trusted certificate once with [`mkcert`](https://github.com/FiloSottile/mkcert) and start `electric-ts` with `--https`:

```bash
mkcert -install
mkcert localhost          # writes localhost.pem and localhost-key.pem

DATABASE_URL="postgres://postgres:password@localhost:5432/mydb" \
ELECTRIC_HTTPS=true \
npm start
```

`ELECTRIC_HTTPS=true` (or the `--https` flag) looks for `localhost.pem` and `localhost-key.pem` in the current directory, `.certs/` or `certs/`. To use other files, set `ELECTRIC_TLS_CERT` and `ELECTRIC_TLS_KEY` instead. Your shape URL is then `https://localhost:3000/v1/shape`.

## The browser connects to your dev server, which proxies to electric-ts

This is the case with the shared-secret pattern, where shape requests go through a route in your app. The limit then applies to your dev server's origin. Many framework dev servers, `next dev` among them, speak only HTTP/1.1, even with their HTTPS option turned on, so six open shapes can also block page loads and hot reload.

Put [Caddy](https://caddyserver.com/) in front of the dev server. The browser talks HTTP/2 to Caddy, and Caddy forwards to your app:

```bash
caddy reverse-proxy --from https://localhost:3001 --to http://localhost:3000
```

Then open `https://localhost:3001`. Nothing changes on the `electric-ts` side.

## Turning HTTP/2 off

`ELECTRIC_HTTP2=false` makes the server speak HTTP/1.1 only. You should not normally need it.
