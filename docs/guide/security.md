# Secure your deployment

The recommended deployment runs Boomerangz as its dedicated unprivileged
account and grants access only to the ZFS roots it manages.

## ZFS delegation

Use the narrowest source and destination roots that meet your needs.

### Source datasets

```sh
sudo zfs allow -u boomerangz \
  bookmark,destroy,hold,mount,release,send,snapshot,userprop \
  tank/data
```

### Destination datasets

This example assumes the recommended `discard=first` layout, where
`backup/boomerangz` is a persistent container:

```sh
sudo zfs allow -u boomerangz \
  canmount,create,destroy,mount,receive:append,rename,userprop \
  backup/boomerangz
```

Add receive-property permissions only for properties you explicitly configure.
Boomerangz uses `receive:append`, not the broader `receive` permission, because
it never requests a forced rollback with `zfs receive -F`. `rename` lets it
replace an empty placeholder it created for an excluded dataset, or for a root
only its members sent to, once that dataset's own replica arrives: it moves the
placeholder aside, receives the replica in its place, and moves the replicas
that were beneath the placeholder back beneath the replica.
For `discard=off`, the configured receive dataset starts absent and can be
destroyed by reseed, so grant the same permissions on its existing parent. See
[Receive path mapping](/reference/properties#receive-path-mapping).
Do not compensate for a delegation error with unrestricted `sudo` or by running
the network-facing daemon as root.

Before receive preparation or streaming begins, Boomerangz checks the
permissions effective for the account that will execute the ZFS operations.
The check includes permissions granted directly to that user, through its
supplementary groups, or to `everyone`, including applicable ancestor grants
and named permission sets. Remote checks run on the receiving endpoint, so local,
restricted-shell, direct-SSH, and native destinations apply the same rules to
their actual execution account.

Each operation checks only what it needs, so a destination missing a
permission that only a rare operation uses, such as `rename` for placeholder
replacement, would otherwise work until that operation runs. The daemon
therefore also checks each destination against the full set above, plus any
receive-property permissions your policies need, when it first reaches the
destination, and reports what is missing as a warning in `boomerangz status`
and in its log. See
[Destination permissions](/operations/#destination-permissions).

## SSH

- use the packaged `boomerangz` account and its
  `/usr/lib/boomerangz/boomerangz-shell` login shell for `ssh-shell`;
- use a separate unprivileged `boomerangz-replication` account for direct SSH,
  with destination-only ZFS delegation and no `sudo` access;
- use a separate Ed25519 key for each trust relationship;
- verify host-key fingerprints out of band;
- configure `identity_file` so Boomerangz selects only the intended key;
- use `restrict` in `authorized_keys`, which disables forwarding, PTY, user-rc,
  agent forwarding, and X11 for that key;
- do not replace the packaged restricted login shell with a general-purpose
  shell; the wrapper admits only `ssh-shell`, while `ssh_shell.replication_roots`
  limits the destination trees exposed through its API;
- protect private keys from world read access and from group or world write
  access.

An `ssh-shell` process reports each receive it serves to the daemon on the
same host over the control socket, so that the daemon's `status` shows it.
The packaged account is the daemon's own and can reach the socket without any
change to its permissions; an `ssh-shell` running as another account, or on a
host with no daemon, serves receives as before and they go unlisted. The
socket accepts these reports only locally: a TCP listener refuses them.

## TCP listeners and pairing

TCP listeners are opt-in and always require TLS plus `token`, `mtls`, or
`mtls+token` authentication.

- `token` authorizes a scoped secret.
- `mtls` authenticates a client certificate.
- `mtls+token` requires both.

Prefer `mtls+token` for replication over an untrusted network. Grant only the
scopes a client needs: `status`, `trigger`, `replicate`, or `admin`.
The `admin` scope includes every operation.

Bind listeners only to intended interfaces and apply host firewall rules.
An empty `replication_roots` list leaves a listener available for authenticated
control but does not expose a destination for replication.

Boomerangz can manage its own private CA and renewable leaf certificates. For
an externally managed server certificate, configure both `tls_cert` and
`tls_key`. Clients use system trust roots unless `pairing_ca` supplies a
specific CA. `pairing_pin_certificate = true` additionally pins the server
public key while retaining normal CA, hostname, validity, and usage checks.

A managed server CA belongs to the listener's name. Renaming a listener that
uses one gives it a new CA, and its clients must be paired again; see
[Rename a listener with a managed identity](./remotes#rename-a-listener-with-a-managed-identity).

## Protect persistent identity

`/var/lib/boomerangz/identity` establishes which installation may manage an
existing dataset lineage. Back it up as part of the host's protected system
state, but never deploy the same identity directory to two active hosts.

Credentials under `/etc/boomerangz/credentials.d` may contain private keys or
tokens. Limit access to administrators and the `boomerangz` group.

## Local control access

The packaged service creates `/run/boomerangz/boomerangz.sock` as
`boomerangz:boomerangz` with mode `0660`; its `/run/boomerangz` directory has
mode `0750`. Add an administrative user to the group when they need to interact
with the running instance without `sudo`:

```sh
sudo usermod --append --groups boomerangz USERNAME
```

The user must sign out and back in before the new membership is available.
Group membership grants access to all operations on the local control API,
including state-changing operations; it is not read-only status access. Add
only trusted daemon administrators, and do not make the socket or its containing
directory world-accessible.
