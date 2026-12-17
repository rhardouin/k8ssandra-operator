---
title: "Preserve legacy system-keyspace replication"
linkTitle: "Preserve legacy replication"
no_list: true
weight: 2
description: Preserve existing system-keyspace replication while adding the first K8ssandra-managed datacenter.
---

## Why preservation is required

An existing datacenter can use a replication factor that differs from the new managed topology. For example, changing `system_auth` from RF 2 to RF 3 before the new datacenter has replicas can make authentication unavailable during migration.

Legacy replication discovery preserves the complete `NetworkTopologyStrategy` maps observed for exactly these keyspaces:

- `system_auth`
- `system_traces`
- `system_distributed`

The maps remain independent. The operator does not normalize their existing datacenter entries to RF 3.

## Complete the operator rollout first

{{% alert title="Required rollout order" color="warning" %}}
Do not create or modify a legacy-RF migration until the K8ssandra Operator Deployment rollout has fully completed and no older manager is still running. Mixed old and new reconcilers are unsupported for this workflow.
{{% /alert %}}

This order is required before creating the `K8ssandraCluster`, not after discovery has started.

## Configure discovery

Use this workflow only when creating a new `K8ssandraCluster`, before any managed `CassandraDatacenter` has been created. Adding seeds to an existing migration does not activate discovery retroactively.

Enrolment is opt-in and explicit. When you create a `K8ssandraCluster` with `additionalSeeds`, set the annotation `k8ssandra.io/legacy-rf-discovery-version` to `"v1"` to preserve the legacy system keyspace replication, or to `"none"` for stock behaviour; a cluster created with seeds and without the annotation is refused, because stock behaviour would overwrite the legacy replication. The `k8ssandra-legacy-rf-enrolment` `ValidatingAdmissionPolicy` (Kubernetes 1.30 or later), shipped with the operator, also refuses to add, change or remove the annotation afterwards, even while the operator is down; switching between `"none"` and no annotation, which both mean stock behaviour, is allowed. Manifests of clusters created with `additionalSeeds` for stock behaviour must therefore carry `"none"` on this fork.

Before creating the migration resource:

1. Confirm that all three keyspaces exist and use `NetworkTopologyStrategy`. Do not alter their current replication maps.
2. Configure `spec.cassandra.additionalSeeds` with reachable source Cassandra contact points: IP addresses or DNS hostnames, without ports. These contact points provide connectivity; they do not define replication topology. Seeds are ordered fallbacks: discovery tries them in order and accepts the first complete, valid answer. The worker resolves a hostname when it runs and tries its addresses (at most 16) in sorted order, one at a time; a hostname that does not resolve counts as an unreachable contact point. Hostnames are stored lower-case, and the managed datacenters receive the hostnames, not the addresses they resolved to, as with stock K8ssandra. Whether Cassandra bootstraps from a hostname-only seed list depends on cass-operator's FQDN seed handling and has not been tested: keep at least one IP seed until it is.
3. If source CQL authentication is enabled, create a namespace-local Secret with non-empty `username` and `password` keys and reference it with `legacyCqlCredentialsSecretRef`.
4. If source CQL TLS is enabled, create a namespace-local Secret containing `ca.crt`. When client certificates are required, also provide both `tls.crt` and `tls.key`, then reference it with `legacyCqlTLSSecretRef`.

```yaml
metadata:
  annotations:
    k8ssandra.io/legacy-rf-discovery-version: "v1"
spec:
  cassandra:
    additionalSeeds:
      - "192.0.2.10"
      - "cassandra-1.legacy.example.com"
    legacyCqlCredentialsSecretRef:
      name: legacy-cql-reader
    legacyCqlTLSSecretRef:
      name: legacy-cql-tls
  externalDatacenters:
    - dc1
```

`externalDatacenters` describes replication topology and, when set, must match the external datacenters observed by discovery. It is not a replacement for `additionalSeeds` connectivity.

Discovery is a pre-creation gate. The operator reads the three live replication maps, accepts one snapshot, revalidates it, and only then creates the first managed `CassandraDatacenter`. If discovery is blocked or the external replication entries drift, the operator does not issue system-keyspace DDL.

## Observe the gate

Check the public discovery phase and reason:

```bash
kubectl get k8c <cluster-name> -n <namespace> \
  -o jsonpath='{.status.legacyRFDiscovery.phase}{"\t"}{.status.legacyRFDiscovery.reason}{"\n"}'
```

Do not proceed until the phase is `Accepted`. After the managed Cassandra nodes are healthy, verify the three live replication maps, complete the required rebuild or repair work, and check ring and authentication health before moving client traffic. Discovery preserves replication configuration; it does not prove that replicas have streamed successfully.

Discovery runs in a worker Job that uses the operator's own image: the digest the operator runs, or its configured image reference when the runtime records the image under another repository (for example an image loaded into kind). Pin the operator image by digest in production so that the worker always runs the same binary as the operator.

When the discovery data plane is not the operator's own cluster, list its ClientConfig context in the operator's `LEGACY_RF_DISCOVERY_CONTEXTS` environment variable (comma-separated, or `*` for all) so that discovery Jobs are watched there. Unset, the operator watches only its own cluster and discovery elsewhere progresses by periodic requeue.

## Accept an intended replication change

The operator never changes the replication of the legacy datacenters. A change made in Cassandra and not requested is drift: the `SystemKeyspaceReplicationReady` condition turns `False` with reason `ExternalReplicationDrift`, and the operator stops issuing DDL on the three system keyspaces, while the rest of the reconcile goes on.

To accept an intended change, apply it with `ALTER KEYSPACE`, then set a new value in `spec.cassandra.legacyReplication.acceptLiveReplication` (for example a date or a ticket):

```yaml
spec:
  cassandra:
    legacyReplication:
      acceptLiveReplication: "2027-01-12-raise-system-auth"
```

The operator re-reads the live replication and records it as a new snapshot revision. It refuses, with reason `ReplicationChangeRefused`, if a legacy datacenter disappeared from a keyspace (retire it instead) or if an unknown datacenter appeared.

## Retire a legacy datacenter

List the datacenter in `spec.cassandra.legacyReplication.retireDatacenters`, and remove it from `externalDatacenters` if you set that field:

```yaml
spec:
  cassandra:
    legacyReplication:
      retireDatacenters:
        - dc1
```

Retirement is permanent: once retired, the operator drops the datacenter from the three system keyspaces again if it reappears there. The operator checks that no application keyspace replicates to the datacenter and, on Cassandra 4.1 and later, that its nodes have left the ring. It then records a new snapshot revision without the datacenter and drops it from the three system keyspaces. Otherwise it refuses, with reason `LegacyDatacenterInUse` or `LegacyDatacenterInRing` in the `SystemKeyspaceReplicationReady` condition and a Warning Event, and checks again every minute.

Two Cassandra rules set the order:

- On 4.0, drop the datacenter from the application keyspaces, move every CQL client off it (new logins on its nodes fail once it leaves `system_auth`), request the retirement, then decommission its nodes.
- On 4.1 and later, drop it from the application keyspaces, move its clients off, decommission its nodes (`nodetool decommission --force` for the last ones), then request the retirement right away: until then, role changes fail because `system_auth` writes use `EACH_QUORUM`.

No operator repairs `system_auth` in a new managed datacenter: run `nodetool repair --full system_auth` there before the last legacy datacenter that holds the roles is retired.

## Release to stock behaviour

Once no legacy datacenter remains and `externalDatacenters` is empty, the operator sets the system keyspaces to the stock target (RF `min(3, size)` per managed datacenter) and moves the discovery phase to `Released`. From then on the cluster follows the stock code path.

Like stock, the operator writes the `k8ssandra.io/initial-system-replication` annotation and adds the matching `-Dcassandra.system_distributed_replication` JVM option to the first datacenter from the start, so the release restarts nothing. The option replaces the replication Cassandra uses for the three system keyspaces it creates. For a keyspace that already exists, Cassandra 4.0 writes it with timestamp 0, so a replication set by `ALTER` wins, and 4.1 and later keep the parameters of a keyspace the node already holds. A legacy replication that was never altered, or a 4.1 seed node that sets up these keyspaces before it has pulled the schema, falls outside these rules: such a node writes them at each keyspace's generation timestamp, which only beats an `ALTER` of `system_traces` made before 1 January 2020 (stock K8ssandra has the same exposure); legacy clusters use `NetworkTopologyStrategy`, which is set by `ALTER`, and managed nodes join through the legacy seeds.

A cluster created by an earlier version of this fork has no such annotation. This version writes it on its first reconcile, and the first datacenter then needs an update: the `K8ssandraCluster` reports `RequiresUpdate` until its next spec change (or the `k8ssandra.io/autoupdate-spec` annotation), which rolls that datacenter. Plan that change, for example the rolling restart planned with the operator upgrade, rather than letting a retirement request trigger it.

After the release, replacing this operator with the upstream release of the same version issues no `ALTER` and restarts nothing.
