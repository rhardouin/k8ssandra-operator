package k8ssandra

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/go-logr/logr"
	"github.com/k8ssandra/cass-operator/pkg/httphelper"
	api "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
	"github.com/k8ssandra/k8ssandra-operator/pkg/cassandra"
	"github.com/k8ssandra/k8ssandra-operator/pkg/result"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// legacyRFTransitionManagement is the Management API surface the snapshot transitions need:
// the schema operations, the keyspace list for the application-keyspace check, and gossip
// endpoint states for the ring-membership check.
type legacyRFTransitionManagement interface {
	legacyRFSchemaManagement
	ListKeyspaces(string) ([]string, error)
	GetEndpointStates() ([]httphelper.EndpointState, error)
}

// legacyRFTransitionRefusal is a request the operator declined; it is reported in the
// SystemKeyspaceReplicationReady condition and as a Warning Event, never as a reconcile error.
type legacyRFTransitionRefusal struct {
	Reason  api.LegacyRFDiscoveryReason
	Message string
}

// legacyRFNonApplicationKeyspaces are keyspaces whose replication never blocks a retirement:
// local system keyspaces, the three keyspaces the snapshot owns, and DSE system keyspaces.
var legacyRFNonApplicationKeyspaces = map[string]struct{}{
	"system": {}, "system_schema": {}, "system_views": {}, "system_virtual_schema": {},
	api.SystemAuthKeyspace: {}, api.SystemTracesKeyspace: {}, api.SystemDistributedKeyspace: {},
	"dse_leases": {}, "dse_perf": {}, "dse_security": {}, "dse_system": {}, "dse_system_local": {},
	"solr_admin": {}, "dse_insights": {}, "dse_insights_local": {}, "dse_analytics": {},
}

// reconcileLegacyRFTransitions applies, at most one per call, the snapshot transitions the
// spec requests: accepting the live replication of the legacy datacenters, retiring legacy
// datacenters, then releasing the cluster to stock behaviour once no legacy datacenter remains.
// When stop is true the caller skips the rest of the system keyspace step: a status write
// requeues, while a refusal lets the rest of the reconcile go on without system keyspace DDL.
func (r *K8ssandraClusterReconciler) reconcileLegacyRFTransitions(
	ctx context.Context,
	kc *api.K8ssandraCluster,
	mgmtAPI legacyRFTransitionManagement,
	managed legacyRFManagedProjection,
	logger logr.Logger,
) (result.ReconcileResult, bool) {
	status := kc.Status.LegacyRFDiscovery
	snapshot := status.AcceptedSnapshot
	requests := kc.Spec.Cassandra.LegacyReplication

	if requests != nil && requests.AcceptLiveReplication != "" &&
		requests.AcceptLiveReplication != status.AcceptedReplicationRequest {
		live, err := readLegacyRFSchema(mgmtAPI)
		if err != nil {
			return result.Error(err), true
		}
		next, refusal, err := acceptLiveLegacyReplication(snapshot, live, managed, legacyRFRetiredSet(kc))
		if err != nil {
			return result.Error(err), true
		}
		if refusal != nil {
			return r.refuseLegacyRFTransition(kc, refusal), true
		}
		logger.Info("Accepting live legacy system keyspace replication", "request", requests.AcceptLiveReplication)
		return r.writeLegacyRFRevision(ctx, kc, next, func(updated *api.LegacyRFDiscoveryStatus) {
			updated.AcceptedReplicationRequest = requests.AcceptLiveReplication
		}, "LegacyReplicationAccepted",
			fmt.Sprintf("Accepted the live replication of the legacy datacenters as snapshot revision %d (request %q).",
				next.Revision, requests.AcceptLiveReplication)), true
	}

	if pending := pendingLegacyRFRetirements(kc); len(pending) != 0 {
		refusal, err := checkLegacyRFRetirement(kc, mgmtAPI, pending)
		if err != nil {
			return result.Error(err), true
		}
		if refusal != nil {
			return r.refuseLegacyRFTransition(kc, refusal), true
		}
		next := retireLegacyDatacenters(snapshot, pending)
		logger.Info("Retiring legacy datacenters from the system keyspaces", "datacenters", pending)
		return r.writeLegacyRFRevision(ctx, kc, next, func(updated *api.LegacyRFDiscoveryStatus) {
			updated.RetiredDatacenters = appendUniqueSorted(updated.RetiredDatacenters, pending)
		}, "LegacyDatacenterRetired",
			fmt.Sprintf("Retired legacy datacenters %s; snapshot revision %d no longer lists them.",
				strings.Join(pending, ", "), next.Revision)), true
	}
	if len(legacyRFSnapshotDatacenters(snapshot)) == 0 && len(kc.Spec.ExternalDatacenters) != 0 {
		return r.refuseLegacyRFTransition(kc, &legacyRFTransitionRefusal{
			Reason: api.LegacyRFReasonReleaseBlocked,
			Message: "No legacy datacenter remains, but spec.externalDatacenters is not empty; " +
				"stock would add those datacenters to the system keyspaces. Remove them to release the cluster.",
		}), true
	}
	return result.Continue(), false
}

// releaseLegacyRFIfComplete moves the cluster to the Released phase once the snapshot lists no
// legacy datacenter and the live system keyspaces match the managed target. From then on the
// cluster takes the stock code path, which makes a later swap to the stock operator a no-op.
func (r *K8ssandraClusterReconciler) releaseLegacyRFIfComplete(
	ctx context.Context,
	kc *api.K8ssandraCluster,
	logger logr.Logger,
) result.ReconcileResult {
	snapshot := kc.Status.LegacyRFDiscovery.AcceptedSnapshot
	if len(legacyRFSnapshotDatacenters(snapshot)) != 0 {
		return result.Continue()
	}
	// Write the initial system replication stock computes for a cluster without it: the fork
	// never writes it, and stock derives a JVM option of the first datacenter from it.
	if err := r.writeStockInitialSystemReplication(ctx, kc); err != nil {
		return result.Error(err)
	}
	updated := kc.DeepCopy()
	next := copyLegacyRFDiscoveryStatus(kc.Status.LegacyRFDiscovery)
	now := metav1.Now()
	next.Phase = api.LegacyRFDiscoveryPhaseReleased
	next.Reason, next.Message = "", "No legacy datacenter remains; the cluster follows stock K8ssandra behaviour."
	next.LastTransitionTime = &now
	updated.Status.LegacyRFDiscovery = &next
	setLegacyRFCondition(updated, corev1.ConditionTrue, "LegacyRFReleased", next.Message)
	if err := PatchLegacyRFDiscoveryStatusCAS(ctx, r.Client, kc, updated); err != nil {
		return result.Error(err)
	}
	logger.Info("Released the cluster from legacy RF discovery")
	r.recordLegacyRFEvent(kc, corev1.EventTypeNormal, "LegacyRFReleased", next.Message)
	kc.Status = updated.Status
	kc.ResourceVersion = updated.ResourceVersion
	return result.RequeueSoon(r.DefaultDelay)
}

func (r *K8ssandraClusterReconciler) writeStockInitialSystemReplication(ctx context.Context, kc *api.K8ssandraCluster) error {
	replication := cassandra.ComputeReplicationFromDatacenters(3, kc.Spec.ExternalDatacenters, kc.Spec.Cassandra.Datacenters[0])
	encoded, err := json.Marshal(replication)
	if err != nil {
		return err
	}
	if kc.Annotations[api.InitialSystemReplicationAnnotation] == string(encoded) {
		return nil
	}
	patch := client.MergeFromWithOptions(kc.DeepCopy(), client.MergeFromWithOptimisticLock{})
	metav1.SetMetaDataAnnotation(&kc.ObjectMeta, api.InitialSystemReplicationAnnotation, string(encoded))
	if err := r.Patch(ctx, kc, patch); err != nil {
		return fmt.Errorf("write stock initial system replication: %w", err)
	}
	return nil
}

func (r *K8ssandraClusterReconciler) writeLegacyRFRevision(
	ctx context.Context,
	kc *api.K8ssandraCluster,
	next *api.LegacyRFSnapshot,
	mutate func(*api.LegacyRFDiscoveryStatus),
	reason, message string,
) result.ReconcileResult {
	hash, err := LegacyRFSnapshotHash(next)
	if err != nil {
		return result.Error(err)
	}
	next.Hash = hash
	updated := kc.DeepCopy()
	status := copyLegacyRFDiscoveryStatus(kc.Status.LegacyRFDiscovery)
	status.AcceptedSnapshot = next
	status.SnapshotHash = hash
	status.Reason, status.Message = "", ""
	mutate(&status)
	updated.Status.LegacyRFDiscovery = &status
	setLegacyRFCondition(updated, corev1.ConditionFalse, reason, message+" The system keyspaces are being aligned.")
	if err := PatchLegacyRFDiscoveryStatusCAS(ctx, r.Client, kc, updated); err != nil {
		return result.Error(err)
	}
	r.recordLegacyRFEvent(kc, corev1.EventTypeNormal, reason, message)
	kc.Status = updated.Status
	kc.ResourceVersion = updated.ResourceVersion
	return result.RequeueSoon(r.DefaultDelay)
}

func (r *K8ssandraClusterReconciler) refuseLegacyRFTransition(
	kc *api.K8ssandraCluster,
	refusal *legacyRFTransitionRefusal,
) result.ReconcileResult {
	r.transitionLegacyRFSchemaCondition(kc, corev1.ConditionFalse, string(refusal.Reason), refusal.Message)
	return result.Continue()
}

func (r *K8ssandraClusterReconciler) recordLegacyRFEvent(kc *api.K8ssandraCluster, eventType, reason, message string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(kc, nil, eventType, reason, "SystemKeyspaceReplicationTransition", message)
	}
}

func setLegacyRFCondition(kc *api.K8ssandraCluster, status corev1.ConditionStatus, reason, message string) {
	now := metav1.Now()
	kc.Status.SetCondition(api.K8ssandraClusterCondition{
		Type: api.SystemKeyspaceReplicationReady, Status: status, Reason: reason,
		Message: message, LastTransitionTime: &now,
	})
}

// acceptLiveLegacyReplication builds the next snapshot revision from the live replication of
// every datacenter that is not managed. It refuses when a legacy datacenter of the current
// snapshot disappeared from a keyspace, or when an unknown datacenter appeared.
func acceptLiveLegacyReplication(
	snapshot *api.LegacyRFSnapshot,
	live legacyRFSchemaLiveReplication,
	managed legacyRFManagedProjection,
	retired map[string]struct{},
) (*api.LegacyRFSnapshot, *legacyRFTransitionRefusal, error) {
	legacy := stringSet(legacyRFSnapshotDatacenters(snapshot))
	inputs := []struct {
		name    string
		current map[string]int32
		live    map[string]string
		target  *map[string]int32
	}{
		{api.SystemAuthKeyspace, snapshot.Replication.SystemAuth, live.SystemAuth, nil},
		{api.SystemTracesKeyspace, snapshot.Replication.SystemTraces, live.SystemTraces, nil},
		{api.SystemDistributedKeyspace, snapshot.Replication.SystemDistributed, live.SystemDistributed, nil},
	}
	next := nextLegacyRFRevision(snapshot)
	inputs[0].target, inputs[1].target, inputs[2].target =
		&next.Replication.SystemAuth, &next.Replication.SystemTraces, &next.Replication.SystemDistributed
	for _, input := range inputs {
		values, err := parseLegacyRFKeyspace(input.name, input.live)
		if err != nil {
			return nil, nil, err
		}
		external := map[string]int32{}
		for datacenter, rf := range values {
			if _, isManaged := managed.Known[datacenter]; isManaged {
				continue
			}
			if _, isRetired := retired[datacenter]; isRetired {
				continue
			}
			if _, isLegacy := legacy[datacenter]; !isLegacy {
				return nil, &legacyRFTransitionRefusal{
					Reason: api.LegacyRFReasonReplicationChangeRefused,
					Message: fmt.Sprintf("Keyspace %s lists datacenter %q, which is neither managed nor a legacy datacenter of the snapshot.",
						input.name, datacenter),
				}, nil
			}
			external[datacenter] = rf
		}
		for datacenter := range input.current {
			if _, found := external[datacenter]; !found {
				return nil, &legacyRFTransitionRefusal{
					Reason: api.LegacyRFReasonReplicationChangeRefused,
					Message: fmt.Sprintf("Keyspace %s no longer lists legacy datacenter %q; retire it with spec.cassandra.legacyReplication.retireDatacenters instead.",
						input.name, datacenter),
				}, nil
			}
		}
		*input.target = external
	}
	return next, nil, nil
}

// pendingLegacyRFRetirements returns the requested datacenters the snapshot still lists, sorted.
func pendingLegacyRFRetirements(kc *api.K8ssandraCluster) []string {
	requests := kc.Spec.Cassandra.LegacyReplication
	if requests == nil {
		return nil
	}
	listed := stringSet(legacyRFSnapshotDatacenters(kc.Status.LegacyRFDiscovery.AcceptedSnapshot))
	pending := []string{}
	for _, datacenter := range requests.RetireDatacenters {
		if _, found := listed[datacenter]; found {
			pending = appendUniqueSorted(pending, []string{datacenter})
		}
	}
	return pending
}

// checkLegacyRFRetirement refuses a retirement while an application keyspace still replicates
// to a datacenter, or, on Cassandra 4.1 and later, while its nodes are still in the ring: from
// 4.1 an ALTER of system_auth that omits a datacenter still in the ring is rejected.
func checkLegacyRFRetirement(
	kc *api.K8ssandraCluster,
	mgmtAPI legacyRFTransitionManagement,
	pending []string,
) (*legacyRFTransitionRefusal, error) {
	keyspaces, err := mgmtAPI.ListKeyspaces("")
	if err != nil {
		return nil, fmt.Errorf("list keyspaces for legacy datacenter retirement: %w", err)
	}
	sort.Strings(keyspaces)
	pendingSet := stringSet(pending)
	var blocking []string
	for _, keyspace := range keyspaces {
		if _, skip := legacyRFNonApplicationKeyspaces[keyspace]; skip {
			continue
		}
		replication, err := mgmtAPI.GetKeyspaceReplication(keyspace)
		if err != nil {
			return nil, fmt.Errorf("read replication of keyspace %s for legacy datacenter retirement: %w", keyspace, err)
		}
		for datacenter := range replication {
			if _, found := pendingSet[datacenter]; found {
				blocking = append(blocking, fmt.Sprintf("%s (%s)", keyspace, datacenter))
			}
		}
	}
	if len(blocking) != 0 {
		sort.Strings(blocking)
		return &legacyRFTransitionRefusal{
			Reason: api.LegacyRFReasonLegacyDatacenterInUse,
			Message: fmt.Sprintf("Cannot retire %s: application keyspaces still replicate to it: %s.",
				strings.Join(pending, ", "), strings.Join(blocking, ", ")),
		}, nil
	}

	if !legacyRFRequiresRingExit(kc) {
		return nil, nil
	}
	states, err := mgmtAPI.GetEndpointStates()
	if err != nil {
		return nil, fmt.Errorf("read endpoint states for legacy datacenter retirement: %w", err)
	}
	var inRing []string
	for _, state := range states {
		if _, found := pendingSet[state.Datacenter]; found && endpointStillInRing(state) {
			inRing = append(inRing, fmt.Sprintf("%s (%s)", state.GetRpcAddress(), state.Datacenter))
		}
	}
	if len(inRing) != 0 {
		sort.Strings(inRing)
		return &legacyRFTransitionRefusal{
			Reason: api.LegacyRFReasonLegacyDatacenterInRing,
			Message: fmt.Sprintf("Cannot retire %s on Cassandra 4.1 or later while its nodes are in the ring: %s. Decommission them first.",
				strings.Join(pending, ", "), strings.Join(inRing, ", ")),
		}, nil
	}
	return nil, nil
}

func legacyRFRequiresRingExit(kc *api.K8ssandraCluster) bool {
	version, err := semver.NewVersion(kc.Spec.Cassandra.ServerVersion)
	if err != nil {
		// An unparsable version takes the stricter rule.
		return true
	}
	return !version.LessThan(semver.MustParse("4.1.0"))
}

// endpointStillInRing reports whether a gossip endpoint still owns tokens: every state other than
// LEFT and removed, a down node included.
func endpointStillInRing(state httphelper.EndpointState) bool {
	status := strings.ToUpper(state.Status)
	if status == "" {
		status = strings.ToUpper(state.StatusWithPort)
	}
	return !strings.HasPrefix(status, "LEFT") && !strings.HasPrefix(status, "REMOVED")
}

func retireLegacyDatacenters(snapshot *api.LegacyRFSnapshot, retired []string) *api.LegacyRFSnapshot {
	next := nextLegacyRFRevision(snapshot)
	for _, datacenter := range retired {
		delete(next.Replication.SystemAuth, datacenter)
		delete(next.Replication.SystemTraces, datacenter)
		delete(next.Replication.SystemDistributed, datacenter)
	}
	retiredSet := stringSet(retired)
	remaining := []string{}
	for _, datacenter := range next.ObservedExternalDCs {
		if _, found := retiredSet[datacenter]; !found {
			remaining = append(remaining, datacenter)
		}
	}
	next.ObservedExternalDCs = remaining
	return next
}

// nextLegacyRFRevision copies snapshot as the next revision, chained to it by hash.
func nextLegacyRFRevision(snapshot *api.LegacyRFSnapshot) *api.LegacyRFSnapshot {
	next := copyLegacyRFSnapshot(snapshot)
	next.Revision = snapshot.Revision + 1
	next.PreviousHash = snapshot.Hash
	next.AcceptedAt = metav1.Now()
	next.Hash = ""
	return next
}

// legacyRFSnapshotDatacenters lists, sorted, every legacy datacenter the snapshot still knows:
// observed in the topology or present in a system keyspace.
func legacyRFSnapshotDatacenters(snapshot *api.LegacyRFSnapshot) []string {
	datacenters := appendUniqueSorted(nil, snapshot.ObservedExternalDCs)
	for _, replication := range []map[string]int32{
		snapshot.Replication.SystemAuth, snapshot.Replication.SystemTraces, snapshot.Replication.SystemDistributed,
	} {
		for datacenter := range replication {
			datacenters = appendUniqueSorted(datacenters, []string{datacenter})
		}
	}
	return datacenters
}

func legacyRFRetiredSet(kc *api.K8ssandraCluster) map[string]struct{} {
	return stringSet(kc.Status.LegacyRFDiscovery.RetiredDatacenters)
}

func appendUniqueSorted(values, additional []string) []string {
	set := stringSet(values)
	result := append([]string{}, values...)
	for _, value := range additional {
		if _, found := set[value]; !found {
			result = append(result, value)
			set[value] = struct{}{}
		}
	}
	sort.Strings(result)
	return result
}
