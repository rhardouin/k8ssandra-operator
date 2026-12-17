package discovery

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	api "github.com/k8ssandra/k8ssandra-operator/apis/k8ssandra/v1alpha1"
	"github.com/stretchr/testify/require"
)

type fakeResolver struct {
	answers map[string][]netip.Addr
	lookups []string
}

func (resolver *fakeResolver) LookupNetIP(_ context.Context, network, host string) ([]netip.Addr, error) {
	if network != "ip" {
		return nil, fmt.Errorf("unexpected network %q", network)
	}
	resolver.lookups = append(resolver.lookups, host)
	answer, found := resolver.answers[host]
	if !found {
		return nil, errors.New("no such host")
	}
	return answer, nil
}

func hostnameAttempt(t *testing.T, rawSeeds ...string) Attempt {
	t.Helper()
	attempt := validAttempt(t)
	var err error
	attempt.OrderedSeeds, attempt.SeedDigest, err = CanonicalizeSeeds(rawSeeds)
	require.NoError(t, err)
	return attempt
}

func newHostnameTestWorker(t *testing.T, observer EndpointObserver, resolver Resolver) *Worker {
	t.Helper()
	worker, err := NewWorker(observer, resolver, fixedClock{now: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)}, time.Minute)
	require.NoError(t, err)
	return worker
}

func TestWorkerResolvesHostnameToSortedPinnedEndpoints(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{"seed.example.test": {
		netip.MustParseAddr("192.0.2.20"), netip.MustParseAddr("::ffff:192.0.2.10"),
		netip.MustParseAddr("192.0.2.10"), netip.MustParseAddr("fe80::1%eth0"),
	}}}
	observer := &recordingObserver{replies: []observerReply{
		{err: errors.New("dial")},
		{candidate: validCandidate("4.0.0", map[string]int32{"legacy-b": 9})},
	}}
	attempt := hostnameAttempt(t, "Seed.Example.Test", "192.0.2.3")

	result, err := newHostnameTestWorker(t, observer, resolver).Discover(context.Background(), attempt)

	require.NoError(t, err)
	require.Equal(t, []string{"seed.example.test:9042", "192.0.2.3:9042"}, attempt.OrderedSeeds)
	require.Equal(t, []string{"seed.example.test"}, resolver.lookups)
	require.Equal(t, []netip.AddrPort{
		netip.MustParseAddrPort("192.0.2.10:9042"), netip.MustParseAddrPort("192.0.2.20:9042"),
	}, observer.calls, "resolved addresses are unmapped, deduplicated, zone-free, sorted and tried one at a time")
	require.Equal(t, []string{"seed.example.test", "seed.example.test"}, observer.serverNames)
	require.Equal(t, 1, observer.maxOpen)
	require.NotNil(t, result.Authoritative)
	require.Equal(t, 0, result.Authoritative.AttemptIndex)
	require.Equal(t, netip.MustParseAddrPort("192.0.2.20:9042"), result.Authoritative.Endpoint)
	require.Equal(t, []EndpointAttemptSummary{
		{AttemptIndex: 0, Endpoint: "seed.example.test:9042", Outcome: EndpointAttemptAccepted},
		{AttemptIndex: 1, Endpoint: "192.0.2.3:9042", Outcome: EndpointAttemptSkipped},
	}, result.AttemptTrace)
}

func TestWorkerFallsBackWhenHostnameDoesNotResolve(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{"empty.example.test": {}}}
	observer := &recordingObserver{replies: []observerReply{
		{candidate: validCandidate("4.0.0", map[string]int32{"legacy-b": 9})},
	}}
	attempt := hostnameAttempt(t, "missing.example.test", "empty.example.test", "192.0.2.3")

	result, err := newHostnameTestWorker(t, observer, resolver).Discover(context.Background(), attempt)

	require.NoError(t, err)
	require.Equal(t, []netip.AddrPort{netip.MustParseAddrPort("192.0.2.3:9042")}, observer.calls)
	require.Equal(t, []string{""}, observer.serverNames, "an IP contact point keeps IP TLS verification")
	require.Equal(t, []EndpointAttemptSummary{
		{AttemptIndex: 0, Endpoint: "missing.example.test:9042", Outcome: EndpointAttemptFailed, Reason: api.LegacyRFReasonContactUnreachable},
		{AttemptIndex: 1, Endpoint: "empty.example.test:9042", Outcome: EndpointAttemptFailed, Reason: api.LegacyRFReasonContactUnreachable},
		{AttemptIndex: 2, Endpoint: "192.0.2.3:9042", Outcome: EndpointAttemptAccepted},
	}, result.AttemptTrace)
}

func TestWorkerBoundsResolvedAddressesAndReportsHighestPrecedenceFailure(t *testing.T) {
	addresses := make([]netip.Addr, MaximumResolvedAddresses+4)
	for index := range addresses {
		addresses[index] = netip.AddrFrom4([4]byte{198, 51, 100, byte(len(addresses) - index)})
	}
	resolver := &fakeResolver{answers: map[string][]netip.Addr{"seed.example.test": addresses}}
	replies := make([]observerReply, MaximumResolvedAddresses)
	for index := range replies {
		replies[index] = observerReply{err: errors.New("dial")}
	}
	replies[3] = observerReply{err: NewBoundaryError(api.LegacyRFReasonAuthenticationRejected, errors.New("private"))}
	observer := &recordingObserver{replies: replies}
	attempt := hostnameAttempt(t, "seed.example.test")

	result, err := newHostnameTestWorker(t, observer, resolver).Discover(context.Background(), attempt)

	require.NoError(t, err)
	require.Len(t, observer.calls, MaximumResolvedAddresses)
	require.Equal(t, netip.MustParseAddrPort("198.51.100.1:9042"), observer.calls[0])
	require.NotNil(t, result.Failure)
	require.Equal(t, api.LegacyRFReasonAuthenticationRejected, result.Failure.Reason)
	require.Equal(t, []EndpointAttemptSummary{
		{AttemptIndex: 0, Endpoint: "seed.example.test:9042", Outcome: EndpointAttemptFailed, Reason: api.LegacyRFReasonAuthenticationRejected},
	}, result.AttemptTrace)
}

func TestDiscoveryResultBindsHostnameContactPointToResolvedEndpoint(t *testing.T) {
	key := []byte("signing-key")
	result, expected := validProtocolResult(t)
	seeds, digest, err := CanonicalizeSeeds([]string{"seed.example.test", "192.0.2.2", "192.0.2.3"})
	require.NoError(t, err)
	result.OrderedSeeds, result.SeedDigest = seeds, digest
	expected.OrderedSeeds, expected.SeedDigest = seeds, digest
	result.Authoritative.Endpoint = netip.MustParseAddrPort("198.51.100.7:9042")
	for index := range result.AttemptTrace {
		result.AttemptTrace[index].Endpoint = seeds[index]
	}
	body, err := SignResult(result, key, api.LegacyRFDiscoveryMaxResultBytes)
	require.NoError(t, err)
	validated, err := ValidateResultEnvelope(body, key, expected)
	require.NoError(t, err)
	require.Equal(t, seeds, validated.OrderedSeeds)

	for _, endpoint := range []netip.AddrPort{
		netip.MustParseAddrPort("198.51.100.7:9043"),
		netip.MustParseAddrPort("[::ffff:198.51.100.7]:9042"),
		{},
	} {
		result.Authoritative.Endpoint = endpoint
		body, err = SignResult(result, key, api.LegacyRFDiscoveryMaxResultBytes)
		require.NoError(t, err)
		_, err = ValidateResultEnvelope(body, key, expected)
		require.Error(t, err, endpoint.String())
	}
}

func TestCQLObserverVerifiesTLSAgainstHostnameContactPoint(t *testing.T) {
	endpoint := netip.MustParseAddrPort("192.0.2.10:9042")
	session, _ := validFakeCQLSession(t, endpoint)
	factory := &fakeCQLFactory{sessions: []*fakeCQLSession{session}}
	options := validCQLObserverOptions()
	options.TLSConfig = &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}
	observer, err := newCQLObserver(options, factory)
	require.NoError(t, err)

	_, err = observer.DiscoverCandidate(context.Background(), endpoint,
		Connection{ExpectedClusterName: "legacy", ServerName: "seed.example.test"})

	require.NoError(t, err)
	require.Equal(t, "seed.example.test", factory.options[0].TLSConfig.ServerName)
	require.Empty(t, options.TLSConfig.ServerName, "the shared TLS configuration must not be mutated")
	config, err := newPinnedClusterConfig(context.Background(), endpoint, factory.options[0])
	require.NoError(t, err)
	require.Equal(t, "seed.example.test", config.SslOpts.ServerName)
	require.Equal(t, []string{"192.0.2.10:9042"}, config.Hosts, "the session stays pinned to the resolved address")
}
