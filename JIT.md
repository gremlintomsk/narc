# On-demand JIT registrations

This opt-in delivery mode never writes a GitHub registration to external storage. The controller dispatches a child, then serves one authenticated request from its prestart helper. Only the helper connects to the HTTPS endpoint. The runner receives one newline-terminated JIT config through a Unix socket.

## Controller

Add a top-level table and omit `[vault]`. Keep the usual GitHub App credentials in a private task directory.

```toml
[jit]
listen = ":9443"
issuer = "https://nomad.example.com"
audience = "narc-jit"
tls_file = "/secrets/jit.pem"
```

Use a dedicated non-CA certificate with DNS SAN `narc.internal` and its matching unencrypted private key in one protected PEM file. A self-signed leaf works. Keep it stable across restarts. The public DER leaf travels in dispatch metadata and pins the helper's TLS 1.3 connection. The controller derives the receipt authentication key from the private key. Drain before changing the certificate or key. Never reuse the GitHub App key. Run `narc -check -config /secrets/narc.toml` for offline TOML and key pair checks.

Restrict the private HTTPS port to trusted helper networks. Keep metrics and health checks on the separate HTTP listener. The issuer must serve the trusted cluster's JWKS at `/.well-known/jwks.json` over HTTPS. Only RS256 and EdDSA signatures are accepted. Allow the controller to read allocations and manage variables under `narc/dispatch/<parent>/*` in its configured namespace, in addition to the job permissions described in the README. Runners need no variable grants.

## Parent job

Keep the existing no-restart and no-reschedule policies and one group with count 1. Require metadata `runner_name`, `narc_target`, `narc_scaleset` and `narc_tls`. Remove the old registration template. Add a dedicated Docker task named `jit` using the controller binary with `-jit-helper` as a prestart sidecar. Use the same non-root UID in both containers. Give the helper this additional identity.

```hcl
identity {
  name        = "narc"
  aud         = ["narc-jit"]
  ttl         = "5m"
  env         = false
  file        = true
  filepath    = "secrets/jit.jwt"
  change_mode = "noop"
}
```

Render the single controller IP and port into the helper's `secrets/jit-address` with `change_mode = "noop"` using native Nomad service discovery. The helper rereads this file and the JWT on retries. Its only shared endpoint is `$NOMAD_ALLOC_DIR/tmp/narc.sock` with mode 0600. Before executing workflow code the main entrypoint must connect once, read one complete nonempty line and pass it to the runner listener. Abort on timeout, a truncated response or EOF. Keep all untrusted tasks out of the allocation until handoff. The helper unlinks the socket on accept and waits for shutdown after delivery.

## Failure semantics

* The controller validates the issuer, audience, expiry, namespace, parent, task and the live allocation against the exact child it dispatched. A durable MAC binds that child, pool and runner to a receipt. A conditional Nomad write spends the receipt before calling GitHub. Each helper retries discovery and temporary failures for up to three minutes after socket connection.
* The controller uses a separate SDK client with retries and redirects disabled for JIT generation. If the response is lost, the receipt stays spent until cleanup. The replacement runner gets a new name.
* Restart before issuance preserves a confirmed pending reservation. A crash before recording dispatch, an unknown GitHub result or a lost response can sacrifice that allocation. A missing receipt never authorizes issuance. A spent receipt prevents a second issue. Failed allocations exit and are replaced subject to demand. Cleanup retries failed record deletions and the next startup sweeps orphans. Check GitHub for stale registrations after failures during deregistration.
* The controller discovers configured scale sets by name and group. It has no ownership database in this mode. It refuses to modify existing labels or settings and never prunes sets. Explicitly review stale sets and new names. Startup validation cannot prove that new labels match workflow intent or roll back an earlier GitHub write.
* Use one controller. Drain before switching delivery modes or changing parents. Protect the Nomad API and clients. Receipt checks cannot defend against privileged users able to replace jobs, roll back state or execute commands inside tasks.
