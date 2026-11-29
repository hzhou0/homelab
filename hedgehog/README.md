# hedgehog

Hedgehog patches critical, actively exploited vulnerabilities in running images, and quarantines
what it can't patch, until the owning team ships a real fix. Its webhooks match every
namespace and it restarts workloads cluster-wide, so it is foundational: cluster-admin installs it,
and the operator agent's workloads are among the things it gates.

Two installs would each gate and patch every namespace the other does not exclude, so one per
cluster is the expected shape even though nothing in the chart collides.

Both webhooks fail open. Hedgehog being down weakens the gate; it never blocks admission. Deleting
the two webhook configurations is the break-glass. A Pod created while Hedgehog is down is also
created without its quarantine label, and keeps running unquarantined until its next restart.

Hedgehog quarantines what it can't patch by labelling the Pod; it never writes network policy, since
it unpacks untrusted images and a compromise there must not be able to open the network. The
policies that enforce the label are deny-only and live with the cluster's other Cilium policies,
beside the LAN carve-out they share. This chart only makes the label immutable once a Pod exists.

Hedgehog never sees a workload's pull secret — it pulls anonymously — so an image only a pull
secret can reach is never scanned. Patched images are pulled by nodes without a pull secret either,
so the destination must be readable that way.

BuildKit runs rootless as a sidecar rather than a shared service: copa builds natively, and sharing
the Pod pins it to Hedgehog's architecture and keeps it reachable on loopback only. Rootless still
needs user namespaces, which is why that one container runs with unconfined seccomp and AppArmor.

## Install

The push credential is the plaintext behind the registry's htpasswd entry for this user.

```sh
read -rs PW
kubectl create namespace hedgehog
kubectl -n hedgehog create secret generic hedgehog-registry \
  --from-literal=username=hedgehog --from-literal=password="$PW"

helm install hedgehog hedgehog -n hedgehog
helm upgrade hedgehog hedgehog -n hedgehog
```

Install after the registry and after the cilium chart's quarantine policies: without them a
quarantine label is set and enforced by nothing.
