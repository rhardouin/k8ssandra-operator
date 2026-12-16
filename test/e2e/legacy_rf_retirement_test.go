package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cassdcapi "github.com/k8ssandra/cass-operator/apis/cassandra/v1beta1"
	api "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
	"github.com/k8ssandra/k8ssandra-operator/test/framework"
	"github.com/k8ssandra/k8ssandra-operator/test/kubectl"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// stockOperatorImage is the upstream release the released cluster is swapped to, pinned by its
// index digest: CI loads the image under test with the same v1.35.0 tag.
const stockOperatorImage = "docker.io/k8ssandra/k8ssandra-operator:v1.35.0@sha256:a3c706e9ca13376f6c3ab80af39d89713cfd2b2f6d9274e5ede72b0facf64f2f"

// legacyRFAppKeyspace is an application keyspace that replicates to legacy-b, so that the
// first retirement request is refused.
const legacyRFAppKeyspace = "legacy_rf_app"

// runLegacyRFRetirementAndRelease retires both legacy datacenters through the spec, checks the
// refusals, the release to stock behaviour, then swaps the operator for the stock image and
// checks that the swap issues no DDL and restarts nothing.
func runLegacyRFRetirementAndRelease(
	t *testing.T,
	ctx context.Context,
	namespace string,
	f *framework.E2eFramework,
	source legacyRFSource,
	cluster *api.K8ssandraCluster,
	scenario legacyRFCassandraScenario,
	evidence *legacyRFEvidence,
) {
	key := client.ObjectKeyFromObject(cluster)
	managedDC := cluster.Spec.Cassandra.Datacenters[0].Meta.Name
	ringExitFirst := !strings.HasPrefix(scenario.Version, "4.0")
	targetPod := waitForLegacyRFTargetReady(t, ctx, namespace, f, cluster).Name
	cql := func(statement string) string {
		output, err := legacyRFExecCql(ctx, f, namespace, source, targetPod, statement)
		require.NoError(t, err, "cql %q: %s", statement, output)
		return output
	}

	if source.Auth {
		// No operator repairs system_auth in a new datacenter: until this repair the legacy roles
		// cannot log in through the target, whose replica is empty.
		options := kubectl.Options{Context: f.DataPlaneContexts[0], Namespace: namespace}
		output, err := kubectl.Exec(options, targetPod, "nodetool", "repair", "--full", api.SystemAuthKeyspace)
		require.NoError(t, err, "repair system_auth: %s", output)
	}

	// 0. A rolling restart with the initial system replication option leaves the legacy RFs alone.
	restartLegacyRFTargetPod(t, ctx, f, namespace, targetPod)
	targetPod = waitForLegacyRFTargetReady(t, ctx, namespace, f, cluster).Name
	waitForLegacyRFLiveReplication(t, ctx, f, namespace, source, targetPod, api.SystemAuthKeyspace,
		map[string]int32{"legacy-a": 2, "legacy-b": 4, managedDC: 1})
	waitForLegacyRFLiveReplication(t, ctx, f, namespace, source, targetPod, api.SystemDistributedKeyspace,
		map[string]int32{"legacy-b": 4, managedDC: 1})
	logLegacyRFStep(evidence, "target restart with the initial system replication option", "legacy RFs unchanged")

	// 1. An application keyspace still replicates to legacy-b: the retirement is refused.
	cql(fmt.Sprintf("CREATE KEYSPACE %s WITH replication = %s", legacyRFAppKeyspace,
		cqlReplicationDynamic(map[string]int32{"legacy-b": 1, managedDC: 1})))
	requestLegacyRFRetirement(t, ctx, f.Client, key, "legacy-b")
	waitForLegacyRFSchemaConditionReason(t, ctx, f.Client, key, string(api.LegacyRFReasonLegacyDatacenterInUse))
	logLegacyRFStep(evidence, "retire legacy-b", "refused: application keyspace")

	// 2. Drop legacy-b from the application keyspace.
	cql(fmt.Sprintf("ALTER KEYSPACE %s WITH replication = %s", legacyRFAppKeyspace,
		cqlReplicationDynamic(map[string]int32{managedDC: 1})))
	if ringExitFirst {
		// 4.1 and later: refused while legacy-b is still in the ring, then decommissioned.
		triggerLegacyRFReconcile(t, ctx, f.Client, key)
		waitForLegacyRFSchemaConditionReason(t, ctx, f.Client, key, string(api.LegacyRFReasonLegacyDatacenterInRing))
		logLegacyRFStep(evidence, "retire legacy-b", "refused: nodes in ring")
		decommissionLegacyRFSourceDatacenter(t, ctx, f, namespace, "legacy-b", targetPod)
		triggerLegacyRFReconcile(t, ctx, f.Client, key)
	} else {
		triggerLegacyRFReconcile(t, ctx, f.Client, key)
	}
	retired := waitForLegacyRFRetired(t, ctx, f.Client, key, "legacy-b")
	require.EqualValues(t, 1, retired.Status.LegacyRFDiscovery.AcceptedSnapshot.Revision)
	require.Equal(t, map[string]int32{"legacy-a": 2}, retired.Status.LegacyRFDiscovery.AcceptedSnapshot.Replication.SystemAuth)
	waitForLegacyRFLiveReplication(t, ctx, f, namespace, source, targetPod, api.SystemAuthKeyspace,
		map[string]int32{"legacy-a": 2, managedDC: 1})
	waitForLegacyRFLiveReplication(t, ctx, f, namespace, source, targetPod, api.SystemDistributedKeyspace,
		map[string]int32{managedDC: 1})
	logLegacyRFStep(evidence, "retire legacy-b", "accepted: revision 1")
	if !ringExitFirst {
		decommissionLegacyRFSourceDatacenter(t, ctx, f, namespace, "legacy-b", targetPod)
	}

	// 3. Retire legacy-a, the last legacy datacenter: the operator then releases the cluster.
	if ringExitFirst {
		decommissionLegacyRFSourceDatacenter(t, ctx, f, namespace, "legacy-a", targetPod)
	}
	beforeRelease := captureLegacyRFSettledState(t, ctx, f, namespace, cluster, source, targetPod)
	requestLegacyRFRetirement(t, ctx, f.Client, key, "legacy-b", "legacy-a")
	released := waitForLegacyRFReleased(t, ctx, f.Client, key)
	require.EqualValues(t, 2, released.Status.LegacyRFDiscovery.AcceptedSnapshot.Revision)
	time.Sleep(time.Minute)
	afterRelease := captureLegacyRFSettledState(t, ctx, f, namespace, cluster, source, targetPod)
	require.Equal(t, beforeRelease.PodUID, afterRelease.PodUID, "the release restarted the target pod")
	require.Equal(t, beforeRelease.RestartCount, afterRelease.RestartCount, "the release restarted Cassandra")
	// The release stops copying the accepted legacy seeds into the CassandraDatacenter, as stock
	// never sets them there; nothing else in its spec may change.
	require.Equal(t, beforeRelease.DatacenterSpec, afterRelease.DatacenterSpec,
		"the release changed the CassandraDatacenter beyond its additionalSeeds")
	for _, keyspace := range []string{api.SystemAuthKeyspace, api.SystemTracesKeyspace, api.SystemDistributedKeyspace} {
		waitForLegacyRFLiveReplication(t, ctx, f, namespace, source, targetPod, keyspace, map[string]int32{managedDC: 1})
	}
	logLegacyRFStep(evidence, "retire legacy-a", "accepted and released")
	if !ringExitFirst {
		decommissionLegacyRFSourceDatacenter(t, ctx, f, namespace, "legacy-a", targetPod)
	}

	// 4. Let the fork settle on the stock code path, then swap to the stock operator.
	before := waitForLegacyRFSettled(t, ctx, f, namespace, cluster, source, targetPod)
	swapToStockOperator(t, ctx, f, namespace)
	waitForStockReconcile(t, ctx, f.Client, key)
	time.Sleep(2 * time.Minute)
	after := captureLegacyRFSettledState(t, ctx, f, namespace, cluster, source, targetPod)
	require.Equal(t, before, after, "swap to the stock operator changed the cluster")
	logs := stockOperatorLogs(t, f, namespace)
	require.Contains(t, logs, "Finished reconciling the k8ssandracluster", "the stock operator never completed a reconcile")
	require.NotContains(t, logs, "successfully altered", "stock operator issued an ALTER after the swap")
	require.NotContains(t, logs, "has wrong replication", "stock operator found replication to fix after the swap")
	logLegacyRFStep(evidence, "swap to stock v1.35.0", "no ALTER, no restart, no CassandraDatacenter change")
}

type legacyRFSettledState struct {
	SchemaVersion     string
	DatacenterGen     int64
	DatacenterHash    string
	DatacenterRV      string
	PodUID            string
	RestartCount      int32
	SystemAuth        string
	SystemTraces      string
	SystemDistributed string
	RequiresUpdate    corev1.ConditionStatus
	// DatacenterSpec is the CassandraDatacenter spec without additionalSeeds, as JSON.
	DatacenterSpec string
}

func captureLegacyRFSettledState(
	t *testing.T,
	ctx context.Context,
	f *framework.E2eFramework,
	namespace string,
	cluster *api.K8ssandraCluster,
	source legacyRFSource,
	targetPod string,
) legacyRFSettledState {
	dcName := cluster.Spec.Cassandra.Datacenters[0].Meta.Name
	dc := &cassdcapi.CassandraDatacenter{}
	require.NoError(t, f.Get(ctx, framework.NewClusterKey(f.DataPlaneContexts[0], namespace, dcName), dc))
	pod := &corev1.Pod{}
	require.NoError(t, f.Get(ctx, framework.NewClusterKey(f.DataPlaneContexts[0], namespace, targetPod), pod))
	var restarts int32
	for _, status := range pod.Status.ContainerStatuses {
		restarts += status.RestartCount
	}
	kc := &api.K8ssandraCluster{}
	require.NoError(t, f.Client.Get(ctx, client.ObjectKeyFromObject(cluster), kc))
	query := func(statement string) string {
		output, err := legacyRFExecCql(ctx, f, namespace, source, targetPod, statement)
		require.NoError(t, err, output)
		return strings.TrimSpace(output)
	}
	replication := func(keyspace string) string {
		return query(fmt.Sprintf("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '%s'", keyspace))
	}
	spec := dc.Spec.DeepCopy()
	spec.AdditionalSeeds = nil
	specJSON, err := json.Marshal(spec)
	require.NoError(t, err)
	return legacyRFSettledState{
		DatacenterSpec:    string(specJSON),
		SchemaVersion:     query("SELECT schema_version FROM system.local"),
		DatacenterGen:     dc.Generation,
		DatacenterHash:    dc.Annotations["k8ssandra.io/resource-hash"],
		DatacenterRV:      dc.ResourceVersion,
		PodUID:            string(pod.UID),
		RestartCount:      restarts,
		SystemAuth:        replication(api.SystemAuthKeyspace),
		SystemTraces:      replication(api.SystemTracesKeyspace),
		SystemDistributed: replication(api.SystemDistributedKeyspace),
		RequiresUpdate:    kc.Status.GetConditionStatus(api.ClusterRequiresUpdate),
	}
}

// waitForLegacyRFSettled waits until two captures a minute apart are equal.
func waitForLegacyRFSettled(
	t *testing.T,
	ctx context.Context,
	f *framework.E2eFramework,
	namespace string,
	cluster *api.K8ssandraCluster,
	source legacyRFSource,
	targetPod string,
) legacyRFSettledState {
	previous := captureLegacyRFSettledState(t, ctx, f, namespace, cluster, source, targetPod)
	deadline := time.Now().Add(15 * time.Minute)
	for time.Now().Before(deadline) {
		time.Sleep(time.Minute)
		waitForLegacyRFTargetReady(t, ctx, namespace, f, cluster)
		current := captureLegacyRFSettledState(t, ctx, f, namespace, cluster, source, targetPod)
		if current == previous {
			return current
		}
		previous = current
	}
	t.Fatalf("cluster did not settle after the release")
	return previous
}

func restartLegacyRFTargetPod(t *testing.T, ctx context.Context, f *framework.E2eFramework, namespace, podName string) {
	pod := &corev1.Pod{}
	key := framework.NewClusterKey(f.DataPlaneContexts[0], namespace, podName)
	require.NoError(t, f.Get(ctx, key, pod))
	uid := pod.UID
	require.NoError(t, f.Delete(ctx, key, pod))
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 5*time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		current := &corev1.Pod{}
		if err := f.Get(ctx, key, current); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return current.UID != uid, nil
	}))
	// cass-operator reports the datacenter Ready again only once Cassandra has started.
	time.Sleep(30 * time.Second)
}

func requestLegacyRFRetirement(t *testing.T, ctx context.Context, writer client.Client, key client.ObjectKey, datacenters ...string) {
	require.NoError(t, wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		cluster := &api.K8ssandraCluster{}
		if err := writer.Get(ctx, key, cluster); err != nil {
			return false, err
		}
		base := cluster.DeepCopy()
		cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{RetireDatacenters: datacenters}
		if err := writer.Patch(ctx, cluster, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return true, nil
	}))
}

func waitForLegacyRFSchemaConditionReason(t *testing.T, ctx context.Context, reader client.Reader, key client.ObjectKey, reason string) {
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 3*time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		cluster := &api.K8ssandraCluster{}
		if err := reader.Get(ctx, key, cluster); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		for _, condition := range cluster.Status.Conditions {
			if condition.Type == api.SystemKeyspaceReplicationReady && condition.Reason == reason {
				return true, nil
			}
		}
		return false, nil
	}), "condition reason %s", reason)
}

func waitForLegacyRFRetired(t *testing.T, ctx context.Context, reader client.Reader, key client.ObjectKey, datacenter string) *api.K8ssandraCluster {
	var observed *api.K8ssandraCluster
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 3*time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		cluster := &api.K8ssandraCluster{}
		if err := reader.Get(ctx, key, cluster); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		status := cluster.Status.LegacyRFDiscovery
		if status == nil {
			return false, nil
		}
		for _, retired := range status.RetiredDatacenters {
			if retired == datacenter {
				observed = cluster
				return true, nil
			}
		}
		return false, nil
	}), "retirement of %s", datacenter)
	return observed
}

func waitForLegacyRFReleased(t *testing.T, ctx context.Context, reader client.Reader, key client.ObjectKey) *api.K8ssandraCluster {
	var observed *api.K8ssandraCluster
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 3*time.Second, 10*time.Minute, true, func(ctx context.Context) (bool, error) {
		cluster := &api.K8ssandraCluster{}
		if err := reader.Get(ctx, key, cluster); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		if status := cluster.Status.LegacyRFDiscovery; status != nil && status.Phase == api.LegacyRFDiscoveryPhaseReleased {
			observed = cluster
			return true, nil
		}
		return false, nil
	}), "release")
	return observed
}

func waitForLegacyRFLiveReplication(
	t *testing.T,
	ctx context.Context,
	f *framework.E2eFramework,
	namespace string,
	source legacyRFSource,
	pod, keyspace string,
	expected map[string]int32,
) {
	var output string
	err := wait.PollUntilContextTimeout(ctx, 5*time.Second, 10*time.Minute, true, func(ctx context.Context) (bool, error) {
		var err error
		output, err = legacyRFExecCql(ctx, f, namespace, source, pod,
			fmt.Sprintf("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '%s'", keyspace))
		if err != nil {
			return false, nil
		}
		for _, dc := range []string{"legacy-a", "legacy-b"} {
			if _, wanted := expected[dc]; !wanted && strings.Contains(output, fmt.Sprintf("'%s':", dc)) {
				return false, nil
			}
		}
		for dc, rf := range expected {
			if !strings.Contains(output, fmt.Sprintf("'%s': '%d'", dc, rf)) {
				return false, nil
			}
		}
		return true, nil
	})
	require.NoError(t, err, "live replication of %s: want %v, last output %s", keyspace, expected, output)
}

// legacyRFExecCql runs CQL on any pod of the cluster, with the source credentials when the
// source requires authentication.
func legacyRFExecCql(ctx context.Context, f *framework.E2eFramework, namespace string, source legacyRFSource, pod, statement string) (string, error) {
	if source.Auth {
		return f.ExecuteCql(ctx, f.DataPlaneContexts[0], namespace, source.ClusterName, pod, statement)
	}
	return f.ExecuteCqlNoAuth(f.DataPlaneContexts[0], namespace, pod, statement)
}

// decommissionLegacyRFSourceDatacenter decommissions the single node of a legacy datacenter
// (--force, since the remaining nodes may hold fewer replicas than its RFs) and deletes its
// CassandraDatacenter so that cass-operator does not restart it.
func decommissionLegacyRFSourceDatacenter(t *testing.T, ctx context.Context, f *framework.E2eFramework, namespace, dcName, observerPod string) {
	pod := firstLegacyRFSourcePod(t, ctx, namespace, f, dcName)
	options := kubectl.Options{Context: f.DataPlaneContexts[0], Namespace: namespace}
	// Judge the decommission by the ring as another node sees it: the exec on the leaving pod dies
	// with it if its container is killed. A decommission that did not complete fails this wait.
	output, err := kubectl.Exec(options, pod.Name, "sh", "-c", "MAX_HEAP_SIZE=128M HEAP_NEWSIZE=32M nodetool decommission --force")
	var status string
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 10*time.Second, 10*time.Minute, true, func(context.Context) (bool, error) {
		var statusErr error
		status, statusErr = kubectl.Exec(options, observerPod, "sh", "-c", "MAX_HEAP_SIZE=128M HEAP_NEWSIZE=32M nodetool status")
		return statusErr == nil && strings.Contains(status, "Datacenter: ") &&
			!strings.Contains(status, "Datacenter: "+dcName+"\n"), nil
	}), "decommission %s (exec error %v): %s; last ring view: %s", dcName, err, output, status)
	dc := &cassdcapi.CassandraDatacenter{}
	dcKey := framework.NewClusterKey(f.DataPlaneContexts[0], namespace, dcName)
	require.NoError(t, f.Get(ctx, dcKey, dc))
	require.NoError(t, f.Delete(ctx, dcKey, dc))
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 5*time.Second, 5*time.Minute, true, func(ctx context.Context) (bool, error) {
		pods := &corev1.PodList{}
		if err := f.List(ctx, framework.NewClusterKey(f.DataPlaneContexts[0], namespace, ""), pods,
			client.MatchingLabels{cassdcapi.DatacenterLabel: dcName}); err != nil {
			return false, err
		}
		return len(pods.Items) == 0, nil
	}))
}

// swapToStockOperator replaces the fork by the stock release: stock CRD, stock image, and no
// enrolment policy, as a Helm or Flux swap to the upstream chart would leave them.
// readStockCRDs reads the v1.35.0 CRDs from the local tag, or fetches the tag from upstream when
// the checkout has no tags (CI checks out a shallow merge commit).
func readStockCRDs(t *testing.T, ctx context.Context) []byte {
	const path = "charts/k8ssandra-operator/crds/k8ssandra-operator-crds.yaml"
	if crds, err := exec.CommandContext(ctx, "git", "show", "v1.35.0:"+path).Output(); err == nil {
		return crds
	}
	output, err := exec.CommandContext(ctx, "git", "fetch", "--no-tags", "--depth=1",
		"https://github.com/k8ssandra/k8ssandra-operator.git", "refs/tags/v1.35.0").CombinedOutput()
	require.NoError(t, err, "fetch the stock v1.35.0 tag: %s", output)
	crds, err := exec.CommandContext(ctx, "git", "show", "FETCH_HEAD:"+path).Output()
	require.NoError(t, err, "read the stock v1.35.0 CRDs")
	return crds
}

func swapToStockOperator(t *testing.T, ctx context.Context, f *framework.E2eFramework, namespace string) {
	kubeContext := f.ControlPlaneContext
	run := func(args ...string) {
		command := exec.CommandContext(ctx, "kubectl", append([]string{"--context", kubeContext}, args...)...)
		output, err := command.CombinedOutput()
		require.NoError(t, err, "kubectl %v: %s", args, output)
	}
	stockCRDs := readStockCRDs(t, ctx)
	crdFile := filepath.Join(t.TempDir(), "stock-crds.yaml")
	require.NoError(t, os.WriteFile(crdFile, stockCRDs, 0o600))
	run("apply", "--server-side", "--force-conflicts", "-f", crdFile)
	run("delete", "--ignore-not-found", "validatingadmissionpolicybinding", "k8ssandra-legacy-rf-enrolment")
	run("delete", "--ignore-not-found", "validatingadmissionpolicy", "k8ssandra-legacy-rf-enrolment")
	run("-n", namespace, "set", "image", "deployment/k8ssandra-operator", "k8ssandra-operator="+stockOperatorImage)
	run("-n", namespace, "rollout", "status", "deployment/k8ssandra-operator", "--timeout=5m")
}

func waitForStockReconcile(t *testing.T, ctx context.Context, writer client.Client, key client.ObjectKey) {
	// An annotation change makes the stock operator reconcile without a spec change: its
	// predicate reacts to generation and annotation changes, not to labels.
	// Retry while the new operator's admission webhook is not routable yet.
	require.NoError(t, wait.PollUntilContextTimeout(ctx, 5*time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		cluster := &api.K8ssandraCluster{}
		if err := writer.Get(ctx, key, cluster); err != nil {
			return false, nil
		}
		base := cluster.DeepCopy()
		metav1.SetMetaDataAnnotation(&cluster.ObjectMeta, "e2e.k8ssandra.io/stock-swap", time.Now().UTC().Format(time.RFC3339))
		return writer.Patch(ctx, cluster, client.MergeFrom(base)) == nil, nil
	}))
}

func stockOperatorLogs(t *testing.T, f *framework.E2eFramework, namespace string) string {
	output, err := exec.Command("kubectl", "--context", f.ControlPlaneContext, "-n", namespace,
		"logs", "deployment/k8ssandra-operator", "--tail=-1").CombinedOutput()
	require.NoError(t, err, string(output))
	return string(output)
}

func logLegacyRFStep(evidence *legacyRFEvidence, operation, outcome string) {
	evidence.Operations = append(evidence.Operations, legacyRFOperationEvidence{
		At: time.Now().UTC(), Operation: operation, Outcome: outcome,
	})
}
