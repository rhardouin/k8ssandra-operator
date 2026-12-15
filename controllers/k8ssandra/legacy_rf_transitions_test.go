package k8ssandra

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/go-logr/logr"
	cassdcapi "github.com/k8ssandra/cass-operator/apis/cassandra/v1beta1"
	"github.com/k8ssandra/cass-operator/pkg/httphelper"
	api "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
	"github.com/k8ssandra/k8ssandra-operator/pkg/cassandra"
	"github.com/k8ssandra/k8ssandra-operator/pkg/clientcache"
	"github.com/k8ssandra/k8ssandra-operator/pkg/config"
	k8ssandralabels "github.com/k8ssandra/k8ssandra-operator/pkg/labels"
	"github.com/k8ssandra/k8ssandra-operator/pkg/mocks"
	testutils "github.com/k8ssandra/k8ssandra-operator/pkg/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// legacyRFTransitionCluster is markedLegacyRFSchemaCluster with legacy datacenters given as
// datacenter -> RF in the three system keyspaces, all of them observed in the topology.
func legacyRFTransitionCluster(t *testing.T, legacy map[string]int32) *api.K8ssandraCluster {
	t.Helper()
	cluster := markedLegacyRFSchemaCluster()
	cluster.Namespace = "default"
	snapshot := cluster.Status.LegacyRFDiscovery.AcceptedSnapshot
	snapshot.ObservedExternalDCs = []string{}
	snapshot.Replication = api.LegacySystemKeyspaceReplication{
		SystemAuth: map[string]int32{}, SystemTraces: map[string]int32{}, SystemDistributed: map[string]int32{},
	}
	for datacenter, rf := range legacy {
		snapshot.ObservedExternalDCs = appendUniqueSorted(snapshot.ObservedExternalDCs, []string{datacenter})
		snapshot.Replication.SystemAuth[datacenter] = rf
		snapshot.Replication.SystemTraces[datacenter] = rf
		snapshot.Replication.SystemDistributed[datacenter] = rf
	}
	snapshot.Hash = ""
	hash, err := LegacyRFSnapshotHash(snapshot)
	require.NoError(t, err)
	snapshot.Hash = hash
	cluster.Status.LegacyRFDiscovery.SnapshotHash = hash
	return cluster
}

// persistLegacyRFTransitionCluster stores cluster in a fake client with the status subresource
// and returns the stored copy, whose resource version matches the stored one.
func persistLegacyRFTransitionCluster(t *testing.T, cluster *api.K8ssandraCluster) (client.Client, *api.K8ssandraCluster) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, api.AddToScheme(scheme))
	initial := cluster.DeepCopy()
	initial.ResourceVersion = ""
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&api.K8ssandraCluster{}).WithObjects(initial).Build()
	stored := &api.K8ssandraCluster{}
	require.NoError(t, fakeClient.Get(context.Background(), client.ObjectKeyFromObject(initial), stored))
	require.NotEmpty(t, stored.ResourceVersion)
	return fakeClient, stored
}

func legacyRFTransitionReconciler(c client.Client) (*K8ssandraClusterReconciler, *legacyRFEventRecorder) {
	recorder := &legacyRFEventRecorder{}
	return &K8ssandraClusterReconciler{
		ReconcilerConfig: &config.ReconcilerConfig{DefaultDelay: time.Second},
		Client:           c,
		Recorder:         recorder,
	}, recorder
}

// setLegacyRFTransitionReads returns the same live replication for the three system keyspaces once.
func setLegacyRFTransitionReads(facade *mocks.ManagementApiFacade, replication map[string]int32) {
	raw := map[string]string{"class": api.NetworkTopologyStrategyClass}
	for datacenter, rf := range replication {
		raw[datacenter] = strconv.Itoa(int(rf))
	}
	for _, keyspace := range []string{api.SystemAuthKeyspace, api.SystemTracesKeyspace, api.SystemDistributedKeyspace} {
		facade.On("GetKeyspaceReplication", keyspace).Return(cloneStringMap(raw), nil).Once()
	}
}

func storedLegacyRFCluster(t *testing.T, c client.Client, cluster *api.K8ssandraCluster) *api.K8ssandraCluster {
	t.Helper()
	stored := &api.K8ssandraCluster{}
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored))
	return stored
}

func requireNoAlter(t *testing.T, facade *mocks.ManagementApiFacade) {
	t.Helper()
	for _, call := range facade.Calls {
		require.NotEqual(t, "AlterKeyspace", call.Method)
	}
}

func TestLegacyRFRetirementRefusedWhileApplicationKeyspaceUsesDatacenter(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3})
	cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{RetireDatacenters: []string{"legacy-b"}}
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	reconciler, recorder := legacyRFTransitionReconciler(fakeClient)
	facade := new(mocks.ManagementApiFacade)
	// Only the application keyspaces are read: an unexpected read of a system keyspace panics.
	facade.On("ListKeyspaces", "").Return([]string{
		"system", "system_schema", "system_auth", "system_traces", "system_distributed", "system_views",
		"system_virtual_schema", "dse_system", "app_other", "app_users",
	}, nil).Once()
	facade.On("GetKeyspaceReplication", "app_other").Return(map[string]string{
		"class": api.NetworkTopologyStrategyClass, "legacy-a": "3",
	}, nil).Once()
	facade.On("GetKeyspaceReplication", "app_users").Return(map[string]string{
		"class": api.NetworkTopologyStrategyClass, "legacy-a": "3", "legacy-b": "3",
	}, nil).Once()
	resourceVersion := stored.ResourceVersion

	result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

	require.NoError(t, result.GetError())
	require.False(t, result.Completed(), "a refusal lets the rest of the reconcile continue")
	facade.AssertExpectations(t)
	requireNoAlter(t, facade)
	condition := legacyRFSchemaCondition(stored)
	require.Equal(t, corev1.ConditionFalse, condition.Status)
	require.Equal(t, string(api.LegacyRFReasonLegacyDatacenterInUse), condition.Reason)
	require.Contains(t, condition.Message, "app_users (legacy-b)")
	require.NotContains(t, condition.Message, "app_other")
	require.Len(t, recorder.events, 1)
	persisted := storedLegacyRFCluster(t, fakeClient, stored)
	require.Equal(t, resourceVersion, persisted.ResourceVersion, "a refusal writes no status")
	require.Equal(t, cluster.Status.LegacyRFDiscovery.SnapshotHash, persisted.Status.LegacyRFDiscovery.SnapshotHash)
	require.Empty(t, persisted.Status.LegacyRFDiscovery.RetiredDatacenters)
}

func TestLegacyRFRetirementRingCheck(t *testing.T) {
	pending := []string{"legacy-b"}
	noApplicationKeyspace := func(facade *mocks.ManagementApiFacade) {
		facade.On("ListKeyspaces", "").Return([]string{"system", "system_auth"}, nil).Once()
	}
	cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3})
	cluster.Spec.Cassandra.ServerVersion = "4.1.5"

	for name, state := range map[string]httphelper.EndpointState{
		"normal":      {Datacenter: "legacy-b", RpcAddress: "10.0.0.2", Status: "NORMAL,-123", IsAlive: "true"},
		"down normal": {Datacenter: "legacy-b", RpcAddress: "10.0.0.2", Status: "NORMAL,-123", IsAlive: "false"},
		"leaving":     {Datacenter: "legacy-b", RpcAddress: "10.0.0.2", StatusWithPort: "LEAVING,-123"},
		"shutdown":    {Datacenter: "legacy-b", RpcAddress: "10.0.0.2", Status: "shutdown,true"},
	} {
		t.Run("refused "+name, func(t *testing.T) {
			facade := new(mocks.ManagementApiFacade)
			noApplicationKeyspace(facade)
			facade.On("GetEndpointStates").Return([]httphelper.EndpointState{
				{Datacenter: "legacy-b", RpcAddress: "10.0.0.1", Status: "LEFT,-1,1700000000000"},
				state,
				{Datacenter: "legacy-a", RpcAddress: "10.0.1.1", Status: "NORMAL,-5"},
			}, nil).Once()

			refusal, err := checkLegacyRFRetirement(cluster, facade, pending)

			require.NoError(t, err)
			require.NotNil(t, refusal)
			require.Equal(t, api.LegacyRFReasonLegacyDatacenterInRing, refusal.Reason)
			require.Contains(t, refusal.Message, "10.0.0.2 (legacy-b)")
			require.NotContains(t, refusal.Message, "10.0.0.1")
			require.NotContains(t, refusal.Message, "legacy-a)")
		})
	}

	t.Run("accepted once every endpoint left", func(t *testing.T) {
		facade := new(mocks.ManagementApiFacade)
		noApplicationKeyspace(facade)
		facade.On("GetEndpointStates").Return([]httphelper.EndpointState{
			{Datacenter: "legacy-b", RpcAddress: "10.0.0.1", Status: "LEFT,-1,1700000000000"},
			{Datacenter: "legacy-b", RpcAddress: "10.0.0.2", StatusWithPort: "removed,uuid,1700000000000"},
			{Datacenter: "legacy-b", RpcAddress: "10.0.0.3", Status: "removed,uuid,1700000000000"},
			{Datacenter: "legacy-a", RpcAddress: "10.0.1.1", Status: "NORMAL,-5"},
		}, nil).Once()

		refusal, err := checkLegacyRFRetirement(cluster, facade, pending)

		require.NoError(t, err)
		require.Nil(t, refusal)
		facade.AssertExpectations(t)
	})

	t.Run("not checked before 4.1", func(t *testing.T) {
		older := cluster.DeepCopy()
		older.Spec.Cassandra.ServerVersion = "4.0.18"
		facade := new(mocks.ManagementApiFacade)
		noApplicationKeyspace(facade)

		refusal, err := checkLegacyRFRetirement(older, facade, pending)

		require.NoError(t, err)
		require.Nil(t, refusal)
		facade.AssertNotCalled(t, "GetEndpointStates")
	})
}

func TestLegacyRFRequiresRingExit(t *testing.T) {
	for version, expected := range map[string]bool{
		"3.11.17": false, "4.0.18": false, "4.1.0": true, "4.1.5": true, "5.0.2": true, "not-a-version": true,
	} {
		cluster := markedLegacyRFSchemaCluster()
		cluster.Spec.Cassandra.ServerVersion = version
		require.Equal(t, expected, legacyRFRequiresRingExit(cluster), version)
	}
}

func TestLegacyRFRetirementAcceptedThenAltersSystemKeyspaces(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3})
	cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{RetireDatacenters: []string{"legacy-b"}}
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	reconciler, recorder := legacyRFTransitionReconciler(fakeClient)
	previousHash := stored.Status.LegacyRFDiscovery.SnapshotHash
	facade := new(mocks.ManagementApiFacade)
	facade.On("ListKeyspaces", "").Return([]string{"system_auth", "app"}, nil).Once()
	facade.On("GetKeyspaceReplication", "app").Return(map[string]string{
		"class": api.NetworkTopologyStrategyClass, "legacy-a": "3", "managed": "3",
	}, nil).Once()

	result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

	require.NoError(t, result.GetError())
	require.True(t, result.IsRequeue())
	facade.AssertExpectations(t)
	requireNoAlter(t, facade)
	persisted := storedLegacyRFCluster(t, fakeClient, stored)
	require.Equal(t, persisted.ResourceVersion, stored.ResourceVersion)
	status := persisted.Status.LegacyRFDiscovery
	snapshot := status.AcceptedSnapshot
	require.Equal(t, api.LegacyRFDiscoveryPhaseAccepted, status.Phase)
	require.Equal(t, int32(1), snapshot.Revision)
	require.Equal(t, previousHash, snapshot.PreviousHash)
	require.NotEqual(t, previousHash, status.SnapshotHash)
	require.True(t, legacyRFSnapshotIsIntact(status))
	for _, replication := range []map[string]int32{
		snapshot.Replication.SystemAuth, snapshot.Replication.SystemTraces, snapshot.Replication.SystemDistributed,
	} {
		require.Equal(t, map[string]int32{"legacy-a": 2}, replication)
	}
	require.Equal(t, []string{"legacy-a"}, snapshot.ObservedExternalDCs)
	require.Equal(t, []string{"legacy-b"}, status.RetiredDatacenters)
	require.Equal(t, "LegacyDatacenterRetired", legacyRFSchemaCondition(persisted).Reason)
	require.Equal(t, corev1.ConditionFalse, legacyRFSchemaCondition(persisted).Status)
	require.Len(t, recorder.events, 1)

	// The next reconcile drops the retired datacenter, still live, from the system keyspaces.
	next := new(mocks.ManagementApiFacade)
	setLegacyRFTransitionReads(next, map[string]int32{"legacy-a": 2, "legacy-b": 3})
	next.On("AlterKeyspace", api.SystemAuthKeyspace, map[string]int{"legacy-a": 2, "managed": 3}).Return(nil).Once()

	result = reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, next, logr.Discard())

	require.NoError(t, result.GetError())
	require.True(t, result.IsRequeue())
	next.AssertExpectations(t)
	next.AssertNotCalled(t, "ListKeyspaces", mock.Anything)
	require.NotEqual(t, string(api.LegacyRFReasonExternalReplicationDrift), legacyRFSchemaCondition(stored).Reason)
	require.Equal(t, api.LegacyRFDiscoveryPhaseAccepted, stored.Status.LegacyRFDiscovery.Phase)
}

func TestLegacyRFAcceptLiveReplication(t *testing.T) {
	t.Run("accepted once per request", func(t *testing.T) {
		cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3})
		cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{AcceptLiveReplication: "CHG-42"}
		fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
		reconciler, _ := legacyRFTransitionReconciler(fakeClient)
		previousHash := stored.Status.LegacyRFDiscovery.SnapshotHash
		facade := new(mocks.ManagementApiFacade)
		setLegacyRFTransitionReads(facade, map[string]int32{"legacy-a": 3, "legacy-b": 3, "managed": 3})

		result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

		require.NoError(t, result.GetError())
		require.True(t, result.IsRequeue())
		requireNoAlter(t, facade)
		status := storedLegacyRFCluster(t, fakeClient, stored).Status.LegacyRFDiscovery
		require.Equal(t, int32(1), status.AcceptedSnapshot.Revision)
		require.Equal(t, previousHash, status.AcceptedSnapshot.PreviousHash)
		require.Equal(t, "CHG-42", status.AcceptedReplicationRequest)
		require.True(t, legacyRFSnapshotIsIntact(status))
		require.Equal(t, map[string]int32{"legacy-a": 3, "legacy-b": 3}, status.AcceptedSnapshot.Replication.SystemAuth,
			"managed datacenters stay out of the snapshot")
		require.Equal(t, "LegacyReplicationAccepted", legacyRFSchemaCondition(stored).Reason)

		// The same request value is not processed again.
		again := new(mocks.ManagementApiFacade)
		recResult, stop := reconciler.reconcileLegacyRFTransitions(context.Background(), stored, again,
			legacyRFManagedReplication(stored), logr.Discard())
		require.False(t, stop)
		require.False(t, recResult.Completed())
		require.Empty(t, again.Calls)
	})

	for name, live := range map[string]map[string]int32{
		"legacy datacenter disappeared": {"legacy-a": 2, "managed": 3},
		"unknown datacenter appeared":   {"legacy-a": 2, "legacy-b": 3, "intruder": 1},
	} {
		t.Run("refused "+name, func(t *testing.T) {
			cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3})
			cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{AcceptLiveReplication: "CHG-43"}
			fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
			reconciler, _ := legacyRFTransitionReconciler(fakeClient)
			resourceVersion := stored.ResourceVersion
			facade := new(mocks.ManagementApiFacade)
			setLegacyRFTransitionReads(facade, live)

			result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

			require.NoError(t, result.GetError())
			require.False(t, result.Completed())
			requireNoAlter(t, facade)
			require.Equal(t, string(api.LegacyRFReasonReplicationChangeRefused), legacyRFSchemaCondition(stored).Reason)
			persisted := storedLegacyRFCluster(t, fakeClient, stored)
			require.Equal(t, resourceVersion, persisted.ResourceVersion)
			require.Empty(t, persisted.Status.LegacyRFDiscovery.AcceptedReplicationRequest)
		})
	}

	t.Run("retired datacenter leftovers are ignored", func(t *testing.T) {
		cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2})
		snapshot := cluster.Status.LegacyRFDiscovery.AcceptedSnapshot
		live := legacyRFSchemaLiveReplication{
			SystemAuth:        map[string]string{"class": api.NetworkTopologyStrategyClass, "legacy-a": "3", "gone": "3"},
			SystemTraces:      map[string]string{"class": api.NetworkTopologyStrategyClass, "legacy-a": "2"},
			SystemDistributed: map[string]string{"class": api.NetworkTopologyStrategyClass, "legacy-a": "2"},
		}
		next, refusal, err := acceptLiveLegacyReplication(snapshot, live, legacyRFManagedProjection{},
			map[string]struct{}{"gone": {}})
		require.NoError(t, err)
		require.Nil(t, refusal)
		require.Equal(t, map[string]int32{"legacy-a": 3}, next.Replication.SystemAuth)
	})
}

func TestLegacyRFReleaseWhenNoLegacyDatacenterRemains(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, nil)
	cluster.Status.LegacyRFDiscovery.RetiredDatacenters = []string{"legacy"}
	cluster.Annotations[api.InitialSystemReplicationAnnotation] = `{"legacy":3}`
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	reconciler, recorder := legacyRFTransitionReconciler(fakeClient)
	facade := new(mocks.ManagementApiFacade)
	setLegacyRFTransitionReads(facade, map[string]int32{"managed": 3})

	result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

	require.NoError(t, result.GetError())
	require.True(t, result.IsRequeue())
	requireNoAlter(t, facade)
	persisted := storedLegacyRFCluster(t, fakeClient, stored)
	require.Equal(t, persisted.ResourceVersion, stored.ResourceVersion)
	require.Equal(t, api.LegacyRFDiscoveryPhaseReleased, persisted.Status.LegacyRFDiscovery.Phase)
	require.Equal(t, "LegacyRFReleased", legacyRFSchemaCondition(persisted).Reason)
	require.Equal(t, corev1.ConditionTrue, legacyRFSchemaCondition(persisted).Status)
	require.Equal(t, cluster.Status.LegacyRFDiscovery.SnapshotHash, persisted.Status.LegacyRFDiscovery.SnapshotHash)
	require.Equal(t, `{"legacy":3}`, persisted.Annotations[api.InitialSystemReplicationAnnotation],
		"the release leaves the initial system replication, already written as stock does, untouched")
	require.Contains(t, recorder.events[len(recorder.events)-1], "LegacyRFReleased")

	require.False(t, legacyRFDiscoveryQualifies(persisted))
	require.False(t, legacyRFDiscoveryGoverns(persisted))
	require.Equal(t, api.LegacyRFDiscoveryPhaseReleased, DecideLegacyRFDiscovery(persisted, true, nil).Phase)
}

// Enrolled clusters write and apply the initial system replication as stock does, so that the
// release and the swap to stock bring no CassandraDatacenter update.
func TestLegacyRFInitialSystemReplicationFollowsStock(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy": 2})
	cluster.Spec.Cassandra.Datacenters[0].Meta.Name = "dc1"
	cluster.Spec.Cassandra.Datacenters[0].Size = 1
	delete(cluster.Annotations, api.InitialSystemReplicationAnnotation)
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	reconciler, _ := legacyRFTransitionReconciler(fakeClient)

	replication, err := reconciler.checkInitialSystemReplication(context.Background(), stored, logr.Discard())

	require.NoError(t, err)
	require.Equal(t, map[string]int{"dc1": 1}, map[string]int(replication))
	persisted := storedLegacyRFCluster(t, fakeClient, stored)
	require.JSONEq(t, `{"dc1":1}`, persisted.Annotations[api.InitialSystemReplicationAnnotation])
}

func TestLegacyRFReleaseBlockedByExternalDatacenters(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, nil)
	// The last legacy datacenter is retired but still listed in externalDatacenters: the plan
	// stays valid, and the release is refused before any Management API call or DDL.
	cluster.Spec.ExternalDatacenters = []string{"legacy"}
	cluster.Spec.Cassandra.LegacyReplication = &api.LegacyReplicationRequests{RetireDatacenters: []string{"legacy"}}
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	reconciler, _ := legacyRFTransitionReconciler(fakeClient)
	resourceVersion := stored.ResourceVersion
	facade := new(mocks.ManagementApiFacade)

	result := reconciler.reconcileAcceptedLegacyRFSchema(context.Background(), stored, facade, logr.Discard())

	require.NoError(t, result.GetError())
	require.False(t, result.Completed())
	require.Empty(t, facade.Calls)
	require.Equal(t, string(api.LegacyRFReasonReleaseBlocked), legacyRFSchemaCondition(stored).Reason)
	persisted := storedLegacyRFCluster(t, fakeClient, stored)
	require.Equal(t, resourceVersion, persisted.ResourceVersion)
	require.Equal(t, api.LegacyRFDiscoveryPhaseAccepted, persisted.Status.LegacyRFDiscovery.Phase)
	require.NotContains(t, persisted.Annotations, api.InitialSystemReplicationAnnotation)
}

func TestLegacyRFReleaseWaitsForLegacyDatacenters(t *testing.T) {
	cluster := legacyRFTransitionCluster(t, map[string]int32{"legacy": 2})
	reconciler, _ := legacyRFTransitionReconciler(nil)

	result := reconciler.releaseLegacyRFIfComplete(context.Background(), cluster, logr.Discard())

	require.False(t, result.Completed())
	require.Equal(t, api.LegacyRFDiscoveryPhaseAccepted, cluster.Status.LegacyRFDiscovery.Phase)
}

func TestValidateLegacyRFStatusMonotonicSnapshotRevisions(t *testing.T) {
	previous := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3}).Status.LegacyRFDiscovery
	chained := func() *api.LegacyRFDiscoveryStatus {
		next := copyLegacyRFDiscoveryStatus(previous)
		snapshot := retireLegacyDatacenters(previous.AcceptedSnapshot, []string{"legacy-b"})
		hash, err := LegacyRFSnapshotHash(snapshot)
		require.NoError(t, err)
		snapshot.Hash = hash
		next.AcceptedSnapshot, next.SnapshotHash = snapshot, hash
		next.RetiredDatacenters = []string{"legacy-b"}
		return &next
	}
	rehash := func(status *api.LegacyRFDiscoveryStatus) {
		status.AcceptedSnapshot.Hash = ""
		hash, err := LegacyRFSnapshotHash(status.AcceptedSnapshot)
		require.NoError(t, err)
		status.AcceptedSnapshot.Hash, status.SnapshotHash = hash, hash
	}

	require.NoError(t, validateLegacyRFStatusMonotonic(previous, chained()))

	unchained := chained()
	unchained.AcceptedSnapshot.PreviousHash = ""
	rehash(unchained)
	require.ErrorContains(t, validateLegacyRFStatusMonotonic(previous, unchained), "cannot be replaced")

	skipped := chained()
	skipped.AcceptedSnapshot.Revision = 2
	rehash(skipped)
	require.ErrorContains(t, validateLegacyRFStatusMonotonic(previous, skipped), "cannot be replaced")

	tampered := chained()
	tampered.AcceptedSnapshot.Replication.SystemAuth["legacy-a"] = 9
	require.ErrorContains(t, validateLegacyRFStatusMonotonic(previous, tampered), "cannot be replaced")

	retired := chained()
	unretired := copyLegacyRFDiscoveryStatus(retired)
	unretired.RetiredDatacenters = nil
	require.ErrorContains(t, validateLegacyRFStatusMonotonic(retired, &unretired), "un-retired")
}

func TestValidateCurrentPlanToleratesPendingRetirements(t *testing.T) {
	snapshot := legacyRFTransitionCluster(t, map[string]int32{"legacy-a": 2, "legacy-b": 3}).Status.LegacyRFDiscovery.AcceptedSnapshot
	plan := LegacyRFCurrentPlan{
		ExpectedClusterName: snapshot.ExpectedClusterName, ServerType: snapshot.ServerType,
		ManagedDatacenterNames: []string{"managed"}, ExternalDatacentersSet: true,
		RetireDatacenters: []string{"legacy-b"},
	}
	for name, test := range map[string]struct {
		external []string
		valid    bool
	}{
		"snapshot set":                    {[]string{"legacy-b", "legacy-a"}, true},
		"snapshot set minus retirements":  {[]string{"legacy-a"}, true},
		"empty":                           {[]string{}, false},
		"other datacenter":                {[]string{"legacy-a", "other"}, false},
		"only the retired datacenter":     {[]string{"legacy-b"}, false},
		"retired datacenter still listed": {[]string{"legacy-a", "legacy-b"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			current := plan
			current.ExternalDatacenters = test.external
			err := ValidateCurrentPlan(snapshot, current)
			if test.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "externalDatacenters must exactly match")
			}
		})
	}
}

func TestLegacyRFSnapshotRevisionFieldsKeepRevisionZeroHash(t *testing.T) {
	snapshot := markedLegacyRFSchemaCluster().Status.LegacyRFDiscovery.AcceptedSnapshot
	require.Zero(t, snapshot.Revision)
	require.Empty(t, snapshot.PreviousHash)

	encoded, err := json.Marshal(snapshot)
	require.NoError(t, err)
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(encoded, &fields))
	require.NotContains(t, fields, "revision")
	require.NotContains(t, fields, "previousHash")

	// The hash of a revision-0 snapshot is the hash of its JSON without the new fields.
	delete(fields, "hash")
	fields["hash"] = json.RawMessage(`""`)
	withoutNewFields, err := json.Marshal(fields)
	require.NoError(t, err)
	var legacy api.LegacyRFSnapshot
	require.NoError(t, json.Unmarshal(withoutNewFields, &legacy))
	hash, err := LegacyRFSnapshotHash(&legacy)
	require.NoError(t, err)
	require.Equal(t, snapshot.Hash, hash)

	revised := copyLegacyRFSnapshot(snapshot)
	revised.Revision, revised.PreviousHash = 1, snapshot.Hash
	revisedHash, err := LegacyRFSnapshotHash(revised)
	require.NoError(t, err)
	require.NotEqual(t, snapshot.Hash, revisedHash, "the revision fields are hashed once set")
}

func TestLegacyRFRetiringLastDatacenterKeepsRequiredFields(t *testing.T) {
	snapshot := legacyRFTransitionCluster(t, map[string]int32{"legacy": 2}).Status.LegacyRFDiscovery.AcceptedSnapshot
	retired := copyLegacyRFSnapshot(retireLegacyDatacenters(snapshot, []string{"legacy"}))
	encoded, err := json.Marshal(retired)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"observedExternalDatacenters":[]`)
	require.Contains(t, string(encoded), `"systemAuth":{}`)
}

// Drift blocks the system keyspace DDL only, but the schema steps that rely on the system
// keyspaces (a managed datacenter decommission here) wait until the replication is ready again.
func TestLegacyRFDriftHoldsManagedDecommission(t *testing.T) {
	cluster := markedLegacyRFSchemaCluster()
	cluster.Spec.Cassandra.Datacenters = append(cluster.Spec.Cassandra.Datacenters[:0:0], cluster.Spec.Cassandra.Datacenters...)
	cluster.Status.Datacenters["leaving"] = api.K8ssandraStatus{DecommissionProgress: api.DecommUpdatingReplication}
	facade := new(mocks.ManagementApiFacade)
	setLegacyRFReads(facade, map[string]string{"class": api.NetworkTopologyStrategyClass, "legacy": "3"})
	factory := &testutils.FakeManagementApiFactory{}
	factory.SetT(t)
	factory.SetAdapter(func(context.Context, *cassdcapi.CassandraDatacenter, client.Client, logr.Logger) (cassandra.ManagementApiFacade, error) {
		return facade, nil
	})
	fakeClient, stored := persistLegacyRFTransitionCluster(t, cluster)
	// Register cass-operator types, so that without the gate the decommission path runs as far as
	// the Management API instead of failing on an unknown kind.
	require.NoError(t, cassdcapi.AddToScheme(fakeClient.Scheme()))
	reconciler, _ := legacyRFTransitionReconciler(fakeClient)
	reconciler.ManagementApi = factory
	reconciler.ClientCache = clientcache.New(fakeClient, fakeClient, fakeClient.Scheme())
	cluster = stored
	leaving := &cassdcapi.CassandraDatacenter{ObjectMeta: metav1.ObjectMeta{
		Name: "leaving", Namespace: cluster.Namespace,
		Labels: k8ssandralabels.CleanedUpByLabels(client.ObjectKeyFromObject(cluster)),
	}}
	require.NoError(t, fakeClient.Create(context.Background(), leaving))
	datacenter := &cassdcapi.CassandraDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "managed"}}

	result := reconciler.checkSchemas(context.Background(), cluster, datacenter, fakeClient, logr.Discard())

	require.NoError(t, result.GetError())
	require.False(t, result.Completed())
	require.Equal(t, string(api.LegacyRFReasonExternalReplicationDrift), legacyRFSchemaCondition(cluster).Reason)
	require.Equal(t, api.DecommUpdatingReplication, cluster.Status.Datacenters["leaving"].DecommissionProgress)
	facade.AssertNotCalled(t, "ListKeyspaces", mock.Anything)
}

func TestLegacyRFOptOutMarkerDoesNotQualify(t *testing.T) {
	cluster := markedLegacyRFSchemaCluster()
	cluster.Status.LegacyRFDiscovery = nil
	require.True(t, legacyRFDiscoveryQualifies(cluster))
	cluster.Annotations[api.LegacyRFDiscoveryMarkerAnnotation] = api.LegacyRFDiscoveryOptOut
	require.False(t, legacyRFDiscoveryQualifies(cluster))
	require.Equal(t, api.LegacyRFDiscoveryPhaseNotRequired, DecideLegacyRFDiscovery(cluster, false, nil).Phase)
}
