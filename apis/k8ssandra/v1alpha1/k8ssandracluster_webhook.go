/*
Copyright 2021.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"context"
	"fmt"
	"net/netip"
	"strings"

	"github.com/Masterminds/semver/v3"
	cassdcapi "github.com/k8ssandra/cass-operator/apis/cassandra/v1beta1"
	"github.com/k8ssandra/cass-operator/pkg/reconciliation"
	medusaapi "github.com/k8ssandra/k8ssandra-operator/apis/medusa/v1alpha1"
	reaperapi "github.com/k8ssandra/k8ssandra-operator/apis/reaper/v1alpha1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/k8ssandra/k8ssandra-operator/pkg/clientcache"
	"github.com/pkg/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

var (
	ErrNumTokens                = fmt.Errorf("num_tokens value can't be changed")
	ErrNoServerVersion          = fmt.Errorf("serverVersion should be set globally or at DC level")
	ErrReaperKeyspace           = fmt.Errorf("reaper keyspace can not be changed")
	ErrNoStorageConfig          = fmt.Errorf("storageConfig must be defined at cluster level or dc level")
	ErrNoResourcesSet           = fmt.Errorf("softPodAntiAffinity requires Resources to be set")
	ErrClusterName              = fmt.Errorf("cluster name can not be changed")
	ErrNoStoragePrefix          = fmt.Errorf("medusa storage prefix must be set when a medusaConfigurationRef is used")
	ErrNoStorageProvider        = fmt.Errorf("medusa storage provider must be set when no medusaConfigurationRef is used")
	ErrNoBucketName             = fmt.Errorf("medusa bucket name must be set when no medusaConfigurationRef is used")
	ErrMedusaMetricsTLS         = fmt.Errorf("medusa serviceProperties.metricsTLS requires serviceProperties.encryption with serverSecretName and clientSecretName")
	ErrNoReaperStorageConfig    = fmt.Errorf("reaper StorageConfig not set")
	ErrNoReaperAccessMode       = fmt.Errorf("reaper StorageConfig.AccessModes not set")
	ErrNoReaperResourceRequests = fmt.Errorf("reaper StorageConfig.Resources.Requests not set")
	ErrNoReaperStorageRequest   = fmt.Errorf("reaper StorageConfig.Resources.Requests.Storage not set")
	ErrNoReaperPerDcWithLocal   = fmt.Errorf("reaper DeploymentModePerDc is only supported when using cassandra storage")
)

// log is for logging in this package.
var webhookLog = logf.Log.WithName("k8ssandracluster-webhook")

func SetupK8ssandraClusterWebhookWithManager(mgr ctrl.Manager, cCache *clientcache.ClientCache) error {
	if mgr == nil {
		return errors.New("setup K8ssandraCluster webhook: manager is required")
	}
	if cCache == nil {
		return errors.New("setup K8ssandraCluster webhook: client cache is required")
	}
	validator := &K8ssandraClusterCustomValidator{clientCache: cCache}
	return ctrl.NewWebhookManagedBy(mgr, &K8ssandraCluster{}).
		WithValidator(validator).
		Complete()
}

// Enrolment in legacy RF discovery is opt-in: the owner sets the marker annotation when the
// cluster is created. The k8ssandra-legacy-rf-enrolment ValidatingAdmissionPolicy forbids adding,
// changing or removing it afterwards, even while this webhook is unavailable.

//+kubebuilder:webhook:path=/validate-k8ssandra-io-v1alpha1-k8ssandracluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=k8ssandra.io,resources=k8ssandraclusters,verbs=create;update,versions=v1alpha1,name=vk8ssandracluster.kb.io,admissionReviewVersions=v1

var _ admission.Validator[*K8ssandraCluster] = &K8ssandraClusterCustomValidator{}

// +kubebuilder:object:generate=false
type K8ssandraClusterCustomValidator struct {
	clientCache *clientcache.ClientCache
}

// ValidateCreate implements webhook.Validator so a webhook will be registered for the type
func (v *K8ssandraClusterCustomValidator) ValidateCreate(ctx context.Context, obj *K8ssandraCluster) (admission.Warnings, error) {
	webhookLog.Info("validate K8ssandraCluster create", "K8ssandraCluster", obj.Name)

	if err := v.validateCluster(obj); err != nil {
		return nil, err
	}
	// Second layer behind the k8ssandra-legacy-rf-enrolment ValidatingAdmissionPolicy.
	if obj.Spec.Cassandra != nil && len(obj.Spec.Cassandra.AdditionalSeeds) != 0 &&
		obj.GetAnnotations()[LegacyRFDiscoveryMarkerAnnotation] == "" {
		return nil, fmt.Errorf("a K8ssandraCluster created with additionalSeeds must set annotation %s to %q (preserve the legacy system keyspace replication) or %q (stock behaviour)",
			LegacyRFDiscoveryMarkerAnnotation, LegacyRFDiscoveryMarkerVersion, LegacyRFDiscoveryOptOut)
	}

	return nil, validateServerVersion(obj.Spec.Cassandra)
}

func validateServerVersion(cassandra *CassandraClusterTemplate) error {
	for _, dc := range cassandra.Datacenters {
		if dc.ServerVersion == "" && cassandra.ServerVersion == "" {
			return ErrNoServerVersion
		}
	}
	return nil
}

func (v *K8ssandraClusterCustomValidator) validateCluster(cluster *K8ssandraCluster) error {
	if err := validateLegacyRFDiscovery(cluster); err != nil {
		return err
	}
	if err := validateLegacyReplicationRequests(cluster); err != nil {
		return err
	}
	if v.clientCache != nil {
		if err := validateK8sContexts(cluster, v.clientCache); err != nil {
			return err
		}
	}
	return validateK8ssandraCluster(cluster)
}

func validateK8sContexts(cluster *K8ssandraCluster, clientCache *clientcache.ClientCache) error {
	if cluster.Spec.Cassandra == nil {
		return nil
	}
	for _, datacenter := range cluster.Spec.Cassandra.Datacenters {
		if _, err := clientCache.GetRemoteClient(datacenter.K8sContext); err != nil {
			return errors.Wrap(err, fmt.Sprintf("unable to find k8sContext %s from ClientConfigs", datacenter.K8sContext))
		}
	}
	return nil
}

func validateK8ssandraCluster(r *K8ssandraCluster) error {
	hasClusterStorageConfig := r.Spec.Cassandra.StorageConfig != nil
	for _, dc := range r.Spec.Cassandra.Datacenters {
		dns1035Errs := validation.IsDNS1035Label(dc.Meta.Name)
		if len(dns1035Errs) > 0 {
			return fmt.Errorf(
				"invalid DC name (you might want to use datacenterName to override the name used in Cassandra): %s",
				strings.Join(dns1035Errs, ", "))
		}

		// StorageConfig must be set at DC or Cluster level
		if dc.StorageConfig == nil && !hasClusterStorageConfig {
			return ErrNoStorageConfig
		}
		// From cass-operator, if AllowMultipleWorkersPerNode is set, Resources must be defined or cass-operator will reject this Datacenter
		if dc.SoftPodAntiAffinity != nil && *dc.SoftPodAntiAffinity {
			if dc.Resources == nil {
				return ErrNoResourcesSet
			}
		}
	}

	if metav1.HasAnnotation(r.ObjectMeta, AutomatedUpdateAnnotation) {
		// Allow only always and once in the annotation
		annotationValue := r.GetAnnotations()[AutomatedUpdateAnnotation]
		if annotationValue != string(AllowUpdateAlways) && annotationValue != string(AllowUpdateOnce) {
			return fmt.Errorf("invalid value for %s annotation: %s", AutomatedUpdateAnnotation, annotationValue)
		}
	}

	if err := ValidateMedusa(r); err != nil {
		return err
	}

	if err := validateReaper(r); err != nil {
		return err
	}

	if err := validateStatefulsetNameSize(r); err != nil {
		return err
	}

	return nil
}

func validateStatefulsetNameSize(r *K8ssandraCluster) error {
	clusterName := r.Name
	if r.Spec.Cassandra.ClusterName != "" {
		clusterName = r.Spec.Cassandra.ClusterName
	}

	for _, dc := range r.Spec.Cassandra.Datacenters {
		realDc := &cassdcapi.CassandraDatacenter{
			ObjectMeta: metav1.ObjectMeta{
				Name: dc.Meta.Name,
			},
			Spec: cassdcapi.CassandraDatacenterSpec{
				ClusterName: clusterName,
			},
		}

		if len(dc.Racks) > 0 {
			for _, rack := range dc.Racks {
				stsName := reconciliation.NewNamespacedNameForStatefulSet(realDc, rack.Name)
				if len(stsName.Name) > 60 {
					return fmt.Errorf("the name of the statefulset for rack %s in DC %s is too long", rack.Name, dc.CassDcName())
				}
			}
		} else {
			stsName := reconciliation.NewNamespacedNameForStatefulSet(realDc, "default")
			if len(stsName.Name) > 60 {
				return fmt.Errorf("the name of the statefulset for DC %s is too long", dc.CassDcName())
			}
		}
	}
	return nil
}

// ValidateUpdate implements webhook.Validator so a webhook will be registered for the type
func (v *K8ssandraClusterCustomValidator) ValidateUpdate(ctx context.Context, oldCluster *K8ssandraCluster, newCluster *K8ssandraCluster) (admission.Warnings, error) {
	webhookLog.Info("validate K8ssandraCluster update", "K8ssandraCluster", newCluster.Name)

	// Second layer behind the k8ssandra-legacy-rf-enrolment ValidatingAdmissionPolicy.
	if stockMarker := func(marker string) string {
		if marker == LegacyRFDiscoveryOptOut {
			return ""
		}
		return marker
	}; stockMarker(oldCluster.GetAnnotations()[LegacyRFDiscoveryMarkerAnnotation]) !=
		stockMarker(newCluster.GetAnnotations()[LegacyRFDiscoveryMarkerAnnotation]) {
		return nil, errors.New("annotation " + LegacyRFDiscoveryMarkerAnnotation + " is immutable")
	}

	if err := v.validateCluster(newCluster); err != nil {
		return nil, err
	}

	// Verify Reaper keyspace is not changed
	oldReaperSpec := oldCluster.Spec.Reaper
	reaperSpec := newCluster.Spec.Reaper
	if reaperSpec != nil && oldReaperSpec != nil {
		if reaperSpec.Keyspace != oldReaperSpec.Keyspace {
			return nil, ErrReaperKeyspace
		}
	}

	if err := validateUpdateNumTokens(oldCluster.Spec.Cassandra, newCluster.Spec.Cassandra); err != nil {
		return nil, err
	}
	if DcRemoved(oldCluster.Spec, newCluster.Spec) && DcAdded(oldCluster.Spec, newCluster.Spec) {
		return nil, fmt.Errorf("renaming, as well as adding and removing DCs at the same time is prohibited as it can cause data loss")
	}
	// Verify that the cluster name override was not changed
	if newCluster.Spec.Cassandra.ClusterName != oldCluster.Spec.Cassandra.ClusterName {
		return nil, ErrClusterName
	}

	// Some of these could be extracted in the cass-operator to reusable methods, do not copy code here.
	// Also, reusing methods from cass-operator allows to follow updates to features if they change in cass-operator,
	// such as allowing rack modifications or expanding PVCs.

	// TODO SoftPodAntiAffinity is not allowed to be modified
	// TODO StorageConfig can not be modified (not Cluster or DC level) in existing datacenters
	// TODO Racks can only be added and only at the end of the list - no other operation is allowed to racks

	if err := validateStatefulsetNameSize(newCluster); err != nil {
		return nil, err
	}

	return nil, nil
}

func validateLegacyRFDiscovery(cluster *K8ssandraCluster) error {
	marker, marked := cluster.GetAnnotations()[LegacyRFDiscoveryMarkerAnnotation]
	if marked && marker != LegacyRFDiscoveryMarkerVersion && marker != LegacyRFDiscoveryOptOut {
		return fmt.Errorf("discovery marker must be %q or %q", LegacyRFDiscoveryMarkerVersion, LegacyRFDiscoveryOptOut)
	}
	marked = marked && marker == LegacyRFDiscoveryMarkerVersion
	if cluster.Spec.Cassandra == nil {
		return nil
	}
	if serverType := cluster.Spec.Cassandra.ServerType; serverType != "" && serverType != ServerDistributionCassandra {
		return nil
	}
	if err := validateLegacyRFSecretReference(
		cluster.Spec.Cassandra.LegacyCqlCredentialsSecretRef,
		"legacy CQL credential Secret",
	); err != nil {
		return err
	}
	if err := validateLegacyRFSecretReference(
		cluster.Spec.Cassandra.LegacyCqlTLSSecretRef,
		"legacy CQL TLS Secret",
	); err != nil {
		return err
	}
	// Only objects carrying the discovery marker are bound by the discovery seed contract. The
	// marker is set by the owner on create to enrol the cluster; other clusters keep the hostname
	// support additionalSeeds has always documented.
	if !marked || len(cluster.Spec.Cassandra.AdditionalSeeds) == 0 {
		return nil
	}
	if len(cluster.Spec.Cassandra.AdditionalSeeds) > LegacyRFDiscoveryMaxSeeds {
		return fmt.Errorf("legacy RF discovery supports at most %d additionalSeeds", LegacyRFDiscoveryMaxSeeds)
	}
	if cluster.Spec.UseExternalSecrets() {
		return errors.New("legacy RF discovery requires the internal Secrets provider")
	}
	return validateLegacyRFSeeds(cluster.Spec.Cassandra.AdditionalSeeds)
}

// validateLegacyReplicationRequests accepts requests only on an enrolled cluster, and only
// non-empty, unique legacy datacenter names that are not managed datacenters.
func validateLegacyReplicationRequests(cluster *K8ssandraCluster) error {
	if cluster.Spec.Cassandra == nil || cluster.Spec.Cassandra.LegacyReplication == nil {
		return nil
	}
	if cluster.GetAnnotations()[LegacyRFDiscoveryMarkerAnnotation] != LegacyRFDiscoveryMarkerVersion {
		return errors.New("spec.cassandra.legacyReplication requires a cluster enrolled in legacy RF discovery")
	}
	managed := map[string]struct{}{}
	for _, datacenter := range cluster.Spec.Cassandra.Datacenters {
		managed[datacenter.CassDcName()] = struct{}{}
	}
	seen := map[string]struct{}{}
	for index, name := range cluster.Spec.Cassandra.LegacyReplication.RetireDatacenters {
		if name == "" || strings.TrimSpace(name) != name {
			return fmt.Errorf("legacyReplication.retireDatacenters[%d] must be a datacenter name", index)
		}
		if _, duplicate := seen[name]; duplicate {
			return fmt.Errorf("legacyReplication.retireDatacenters lists %q twice", name)
		}
		if _, isManaged := managed[name]; isManaged {
			return fmt.Errorf("legacyReplication.retireDatacenters lists managed datacenter %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

func validateLegacyRFSecretReference(reference *corev1.LocalObjectReference, fieldName string) error {
	if reference == nil {
		return nil
	}
	if validationErrors := validation.IsDNS1123Subdomain(reference.Name); len(validationErrors) > 0 {
		return fmt.Errorf("%s name is invalid: %s", fieldName, strings.Join(validationErrors, ", "))
	}
	return nil
}

func validateLegacyRFSeeds(seeds []string) error {
	for index, seed := range seeds {
		if _, err := CanonicalLegacyRFSeedHost(seed); err != nil {
			return fmt.Errorf("additionalSeeds[%d] %s", index, err.Error())
		}
	}
	return nil
}

// CanonicalLegacyRFSeedHost returns the canonical host of an enrolled additionalSeeds entry: an IP
// literal without port or zone (IPv4-mapped IPv6 unmapped), or a lower-cased DNS-1123 hostname.
// A hostname whose last label is numeric is rejected so that it can never be read as an IP address.
func CanonicalLegacyRFSeedHost(seed string) (string, error) {
	const invalid = "must be an IP literal or a DNS hostname, without whitespace, port or zone"
	if seed == "" || strings.TrimSpace(seed) != seed {
		return "", errors.New(invalid)
	}
	if address, err := netip.ParseAddr(seed); err == nil {
		if address.Zone() != "" {
			return "", errors.New(invalid)
		}
		return address.Unmap().String(), nil
	}
	host := strings.ToLower(seed)
	labels := strings.Split(host, ".")
	if len(validation.IsDNS1123Subdomain(host)) > 0 || strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return "", errors.New(invalid)
	}
	return host, nil
}

func validateUpdateNumTokens(
	oldCassandra *CassandraClusterTemplate,
	newCassandra *CassandraClusterTemplate,
) error {
	oldNumTokensPerDc, err := numTokensPerDc(oldCassandra)
	if err != nil {
		return err
	}
	newNumTokensPerDc, err := numTokensPerDc(newCassandra)
	if err != nil {
		return err
	}

	for dcName, newNumTokens := range newNumTokensPerDc {
		oldNumTokens, oldExists := oldNumTokensPerDc[dcName]
		if oldExists && oldNumTokens != newNumTokens {
			return ErrNumTokens
		}
	}
	return nil
}

func numTokensPerDc(cassandra *CassandraClusterTemplate) (map[string]interface{}, error) {
	var globalNumTokens interface{}
	globalConfig := cassandra.CassandraConfig
	if globalConfig != nil {
		globalNumTokens = globalConfig.CassandraYaml["num_tokens"]
	}

	numTokensPerDc := make(map[string]interface{})
	for _, dc := range cassandra.Datacenters {
		var numTokens interface{}
		// Try to set from DC config
		config := dc.CassandraConfig
		if config != nil {
			numTokens = config.CassandraYaml["num_tokens"]
		}
		// Otherwise, try from global config
		if numTokens == nil {
			numTokens = globalNumTokens
		}
		// Otherwise, use version-specific default
		if numTokens == nil {
			versionString := dc.ServerVersion
			if versionString == "" {
				versionString = cassandra.ServerVersion
			}
			if versionString == "" {
				return nil, ErrNoServerVersion
			}
			version, err := semver.NewVersion(versionString)
			if err != nil {
				return nil, err
			}
			if cassandra.ServerType.IsCassandra() && version.Major() == 3 {
				numTokens = float64(256)
			} else {
				numTokens = float64(16)
			}
		}
		numTokensPerDc[dc.Meta.Name] = numTokens
	}
	return numTokensPerDc, nil
}

// ValidateDelete implements webhook.Validator so a webhook will be registered for the type
func (v *K8ssandraClusterCustomValidator) ValidateDelete(ctx context.Context, obj *K8ssandraCluster) (admission.Warnings, error) {
	return nil, nil
}

func ValidateMedusa(r *K8ssandraCluster) error {
	if r.Spec.Medusa == nil {
		return nil
	}
	if err := validateMedusaMetrics(r.Spec.Medusa.ServiceProperties); err != nil {
		return err
	}
	if r.Spec.Medusa.MedusaConfigurationRef.Name != "" {
		return validateMedusaWithConfigRef(r.Spec.Medusa)
	}
	return validateMedusaWithoutConfigRef(r.Spec.Medusa)
}

func validateMedusaMetrics(service medusaapi.Service) error {
	if service.MetricsTLS && !service.MetricsTLSEnabled() {
		return ErrMedusaMetricsTLS
	}
	port := service.MetricsPortOrDefault()
	if port == service.GrpcPortOrDefault() {
		return fmt.Errorf("medusa serviceProperties.metricsPort %d conflicts with the Medusa gRPC port", port)
	}
	return nil
}

// validateMedusaWithConfigRef validates Medusa configuration when a MedusaConfigurationRef is provided.
func validateMedusaWithConfigRef(medusa *medusaapi.MedusaClusterTemplate) error {
	// Verify the Medusa storage prefix is explicitly set
	if medusa.StorageProperties.Prefix == "" {
		return ErrNoStoragePrefix
	}
	// Verify that the referenced MedusaConfig is namespace-local
	if medusa.MedusaConfigurationRef.Namespace != "" {
		return errors.New("Medusa config must be namespace local")
	}
	ref := medusa.MedusaConfigurationRef
	if ref.APIVersion != "" ||
		ref.Kind != "" ||
		ref.FieldPath != "" ||
		ref.ResourceVersion != "" ||
		ref.UID != "" {
		return errors.New("Medusa config invalid, invalid field used")
	}
	// Verify that only one of storage secret reference or MedusaConfiguration reference is provided
	if medusa.StorageProperties.StorageSecretRef.Name != "" {
		return errors.New("Both Medusa Configuration Reference and Storage Secret Reference cannot be specified at same time")
	}
	return nil
}

// validateMedusaWithoutConfigRef validates Medusa configuration when no MedusaConfigurationRef is provided.
func validateMedusaWithoutConfigRef(medusa *medusaapi.MedusaClusterTemplate) error {
	if medusa.StorageProperties.StorageProvider == "" {
		return ErrNoStorageProvider
	}
	if medusa.StorageProperties.BucketName == "" {
		return ErrNoBucketName
	}
	return nil
}

func validateReaper(r *K8ssandraCluster) error {
	if r.Spec.Reaper == nil {
		return nil
	}
	if r.Spec.Reaper.StorageType == reaperapi.StorageTypeLocal && r.Spec.Reaper.StorageConfig == nil {
		return ErrNoReaperStorageConfig
	}
	if r.Spec.Reaper.StorageType == reaperapi.StorageTypeLocal {
		// we're checking for validity of the storage config in Reaper's webhook too, so this is a duplicate of that
		// for now, I don't see a better way of reusing code to validate the storage config
		// not checking StorageClassName because Kubernetes will use a default one if it's not set
		if r.Spec.Reaper.StorageConfig.AccessModes == nil {
			return ErrNoReaperAccessMode
		}
		if r.Spec.Reaper.StorageConfig.Resources.Requests == nil {
			return ErrNoReaperResourceRequests
		}
		if r.Spec.Reaper.StorageConfig.Resources.Requests.Storage().IsZero() {
			return ErrNoReaperStorageRequest
		}
	}
	if r.Spec.Reaper.StorageType == reaperapi.StorageTypeLocal && r.Spec.Reaper.DeploymentMode == reaperapi.DeploymentModePerDc {
		return ErrNoReaperPerDcWithLocal
	}
	return nil
}
