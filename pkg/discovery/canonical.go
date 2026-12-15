package discovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"

	api "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
)

// CanonicalizeSeeds validates, normalizes, and deduplicates contact points in spec order.
// A canonical contact point is "host:9042" where host is an unmapped IP literal or a lower-cased
// DNS hostname; an IP contact point keeps the netip.AddrPort string form.
func CanonicalizeSeeds(rawSeeds []string) ([]string, string, error) {
	canonical := make([]string, 0, len(rawSeeds))
	seen := make(map[string]struct{}, len(rawSeeds))
	for index, rawSeed := range rawSeeds {
		host, err := api.CanonicalLegacyRFSeedHost(rawSeed)
		if err != nil {
			return nil, "", fmt.Errorf("canonicalize contact point %d: %w", index, err)
		}
		contact := net.JoinHostPort(host, cqlPort)
		if _, duplicate := seen[contact]; duplicate {
			continue
		}
		seen[contact] = struct{}{}
		canonical = append(canonical, contact)
	}
	if len(canonical) == 0 {
		return nil, "", errors.New("at least one contact point is required")
	}
	digest, err := SeedDigest(canonical)
	if err != nil {
		return nil, "", fmt.Errorf("digest canonical contact points: %w", err)
	}
	return canonical, digest, nil
}

// ContactPointHost returns the host of a canonical contact point, as stored in accepted seeds.
func ContactPointHost(contact string) string {
	host, _, err := net.SplitHostPort(contact)
	if err != nil {
		return ""
	}
	return host
}

// canonicalContactPointHost returns the host of a canonical contact point, or an error.
func canonicalContactPointHost(contact string) (string, error) {
	host, port, err := net.SplitHostPort(contact)
	if err != nil || port != cqlPort {
		return "", errors.New("contact point is not a canonical CQL endpoint")
	}
	canonicalHost, err := api.CanonicalLegacyRFSeedHost(host)
	if err != nil || canonicalHost != host || net.JoinHostPort(host, port) != contact {
		return "", errors.New("contact point is not a canonical CQL endpoint")
	}
	return host, nil
}

// SeedDigest computes an order-sensitive digest of canonical contact points.
func SeedDigest(seeds []string) (string, error) {
	for index, seed := range seeds {
		if _, err := canonicalContactPointHost(seed); err != nil {
			return "", fmt.Errorf("seed %d is not a canonical CQL endpoint", index)
		}
	}
	encoded, err := json.Marshal(append([]string{}, seeds...))
	if err != nil {
		return "", fmt.Errorf("encode ordered seeds: %w", err)
	}
	return digestBytes(encoded), nil
}

// ParseReplicationFactor parses an ASCII decimal RF in the Cassandra int32 range.
func ParseReplicationFactor(raw string) (int32, error) {
	if raw == "" {
		return 0, errors.New("replication factor is empty")
	}
	for _, character := range []byte(raw) {
		if character < '0' || character > '9' {
			return 0, errors.New("replication factor must contain ASCII decimal digits only")
		}
	}
	value, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || value < 1 {
		return 0, errors.New("replication factor must be between 1 and 2147483647")
	}
	return int32(value), nil
}

// CanonicalizeNetworkTopologyStrategy accepts only Cassandra's supported NTS aliases.
func CanonicalizeNetworkTopologyStrategy(strategy string) (string, error) {
	switch strategy {
	case api.NetworkTopologyStrategyClass, api.NetworkTopologyStrategyQualifiedClass:
		return api.NetworkTopologyStrategyQualifiedClass, nil
	default:
		return "", fmt.Errorf("unsupported replication strategy %q", strategy)
	}
}

// BindingsDigest deterministically hashes fully qualified Secret metadata.
func BindingsDigest(bindings []SecretBinding) (string, error) {
	canonical, err := canonicalBindings(bindings)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("encode qualified Secret bindings: %w", err)
	}
	return digestBytes(encoded), nil
}

func canonicalBindings(bindings []SecretBinding) ([]SecretBinding, error) {
	canonical := make([]SecretBinding, len(bindings))
	for index, binding := range bindings {
		if binding.Purpose == "" || binding.Namespace == "" || binding.Name == "" || binding.ResourceVersion == "" {
			return nil, fmt.Errorf("binding %d is not fully qualified", index)
		}
		canonical[index] = binding
		canonical[index].Keys = append([]string(nil), binding.Keys...)
		sort.Strings(canonical[index].Keys)
	}
	sort.Slice(canonical, func(left, right int) bool {
		return bindingKey(canonical[left]) < bindingKey(canonical[right])
	})
	return canonical, nil
}

func bindingKey(binding SecretBinding) string {
	return strings.Join([]string{
		binding.Purpose, binding.SourceContext, binding.Namespace,
		binding.Name, binding.ResourceVersion, strings.Join(binding.Keys, "\x00"),
	}, "\x00")
}

// FingerprintObservation hashes identity, topology, and schema independently.
func FingerprintObservation(observation SourceObservation) (CandidateFingerprints, error) {
	if err := validateObservationFields(observation); err != nil {
		return CandidateFingerprints{}, err
	}
	identity, err := json.Marshal(struct {
		ClusterName   string                 `json:"clusterName"`
		ServerType    api.ServerDistribution `json:"serverType"`
		SourceVersion string                 `json:"sourceVersion"`
		Partitioner   string                 `json:"partitioner"`
	}{observation.ClusterName, observation.ServerType, observation.SourceVersion, observation.Partitioner})
	if err != nil {
		return CandidateFingerprints{}, fmt.Errorf("encode source identity: %w", err)
	}
	topology, err := canonicalTopology(observation.Topology)
	if err != nil {
		return CandidateFingerprints{}, err
	}
	schema, err := json.Marshal(struct {
		SchemaVersion string `json:"schemaVersion"`
	}{observation.SchemaVersion})
	if err != nil {
		return CandidateFingerprints{}, fmt.Errorf("encode schema identity: %w", err)
	}
	return CandidateFingerprints{
		Identity: digestBytes(identity), Topology: digestBytes(topology), Schema: digestBytes(schema),
	}, nil
}

func validateObservationFields(observation SourceObservation) error {
	if observation.ClusterName == "" || observation.ServerType == "" || observation.SourceVersion == "" ||
		observation.Partitioner == "" || observation.SchemaVersion == "" {
		return errors.New("source observation has incomplete identity or schema fields")
	}
	if len(observation.Topology) == 0 {
		return errors.New("source observation has no topology hosts")
	}
	return nil
}

func canonicalTopology(hosts []TopologyHost) ([]byte, error) {
	canonical := append([]TopologyHost(nil), hosts...)
	for index := range canonical {
		if !canonical[index].Address.IsValid() || canonical[index].Address.Zone() != "" ||
			canonical[index].HostID == "" || canonical[index].Datacenter == "" {
			return nil, fmt.Errorf("topology host %d is incomplete", index)
		}
		canonical[index].Address = canonical[index].Address.Unmap()
	}
	sort.Slice(canonical, func(left, right int) bool {
		return topologyKey(canonical[left]) < topologyKey(canonical[right])
	})
	for index := 1; index < len(canonical); index++ {
		if topologyKey(canonical[index-1]) == topologyKey(canonical[index]) {
			return nil, errors.New("source topology contains a duplicate host observation")
		}
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("encode source topology: %w", err)
	}
	return encoded, nil
}

func topologyKey(host TopologyHost) string {
	return host.Address.String() + "\x00" + host.HostID + "\x00" + host.Datacenter
}

func equalFingerprints(left, right CandidateFingerprints) bool {
	return left == right
}

func equalBindings(left, right []SecretBinding) (bool, error) {
	leftDigest, err := BindingsDigest(left)
	if err != nil {
		return false, err
	}
	rightDigest, err := BindingsDigest(right)
	if err != nil {
		return false, err
	}
	return bytes.Equal([]byte(leftDigest), []byte(rightDigest)), nil
}

func digestBytes(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}
