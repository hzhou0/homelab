# registry

Zot is the cluster's own image registry. Reads are anonymous so that nodes pull with no pull secret
and no node-level registry configuration; only named users push. It is served through the internal
gateway, so nodes see a publicly trusted certificate and need no insecure-registry exception.

Zot was chosen over the alternatives for that read/write split: plain `distribution` can only
authenticate the whole registry, and Harbor brings a database and a cache for what is one push user.

Storage is a node-local volume, deliberately not replicated: what lands here can be rebuilt, so
losing the node costs a rebuild, not data. Until the rebuild, a workload pinned to a lost image
cannot start.

Anything that rewrites workloads to images served here must leave this registry's own namespace
alone, or it could leave the registry unable to pull itself.

## Install

Zot reads bcrypt entries only. Run `htpasswd` interactively so the password stays out of shell
history, and keep the plaintext: the pushing client's Secret needs it.

```sh
htpasswd -nB hedgehog   # or: docker run --rm -it httpd:2.4-alpine htpasswd -nB hedgehog

kubectl create namespace registry
kubectl -n registry create secret generic registry-htpasswd \
  --from-literal=htpasswd='hedgehog:$2y$05$...'

helm install registry registry -n registry
helm upgrade registry registry -n registry
```

The release name `registry` is assumed by the route, which targets the Service the release names.
The namespace must exist before the cilium chart publishes that route, since its ReferenceGrant is
created there.
