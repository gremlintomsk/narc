# Vault KV v2 storage

Use this backend to keep JIT registrations and scale set ownership outside Nomad Variables. The controller still needs the Nomad API for dispatch, scaling and lifecycle events. Restrict access to that API. A principal that can replace the controller or change runner jobs can also change the templates that access secrets.

## Controller

Add a top-level table to the controller config. Omitting it selects Nomad Variables. An incomplete table fails validation. There is no fallback when Vault fails.

```toml
[vault]
address = "https://vault.example.com:8200"
mount = "kv"
prefix = "ci/runners"
token_file = "/secrets/vault_token"
```

Use a dedicated prefix for each controller and Nomad namespace. Mount and prefix are relative paths with no leading or trailing slashes. Use simple path components for scale set names and parent job IDs (letters, digits, underscores, dots and hyphens, beginning with a letter, digit or underscore). Use a TLS endpoint with a trusted CA and direct access to an active Vault node or a request-forwarding load balancer. Redirects fail closed.

The controller rereads its token file on every request. With Nomad workload identities use a dedicated Vault role, `env = false` and `disable_file = false` on the **controller only**. Make sure the process can read the file. Supply the GitHub App credentials separately, e.g. via a Vault template. Do not copy the default Nomad Variable credential example to a cluster where Variables are unprotected.

The following Vault policy covers the default state path and one parent named `linux`. Repeat the two parent-specific rules for each additional job. The controller lists names and permanently deletes KV metadata on cleanup. Keep unrelated keys out of these paths. Leave mandatory CAS disabled on the ownership key. JIT writes use CAS 0 to prevent accidental overwrites.

```hcl
path "kv/data/ci/runners/narc/state" {
  capabilities = ["create", "read", "update"]
}
path "kv/data/ci/runners/nomad/jobs/linux/*" {
  capabilities = ["create", "update"]
}
path "kv/metadata/ci/runners/nomad/jobs/linux/*" {
  capabilities = ["list", "delete"]
}
```

## Runner template

Give the Nomad template renderer a separate Vault role bound to the corresponding workload. The only required policy for this parent is:

```hcl
path "kv/data/ci/runners/nomad/jobs/linux/*" {
  capabilities = ["read"]
}
```

In the runner task, hide the token from the executable and replace the `nomadVar` lookup in the existing template. Keep the template ownership appropriate to the runner user.

```hcl
vault {
  role         = "runner-linux"
  env          = false
  disable_file = true
  change_mode  = "noop"
}

template {
  destination = "secrets/jitconfig"
  change_mode = "noop"
  perms       = "0400"
  data        = <<-EOT
    {{- with secret (printf "kv/data/ci/runners/nomad/jobs/%s/%s" (env "NOMAD_JOB_PARENT_ID") (env "NOMAD_META_runner_name")) }}{{ .Data.data.jitconfig }}{{ end }}
  EOT
}
```

The example writes a standalone file. For a VM, substitute the same lookup inside the seed template. A failed JIT write prevents dispatch. The secret stays available through Nomad agent restarts until the allocation ends. Startup sweeps orphan registrations from the configured backend for each configured parent.

## Migration

Drain all children before changing backends or prefixes. Verify cleanup on the old backend and migrate the ownership record at `nomad.state_variable` under controlled access if reusing the existing scale sets. Without the record the controller cannot retire previously owned sets automatically. Update the parent templates before starting the controller. No JIT registrations should be copied between backends.

Vault removes the need for Nomad **variable** grants. Keep the job capabilities in the controller policy and use Nomad ACLs and workload identity for least privilege. Disabling Nomad ACLs still leaves a control-plane exposure. Vault cannot protect against unrestricted job submission.
