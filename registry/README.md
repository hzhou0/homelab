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
