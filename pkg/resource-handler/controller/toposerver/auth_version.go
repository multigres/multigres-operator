package toposerver

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/util/version"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

var errUnsupportedEtcdAuthVersion = errors.New("unsupported etcd version")

func checkEtcdAuthVersion(
	ctx context.Context, ts *api.TopoServer, c EtcdMaintenanceClient, clusterID uint64,
) error {
	ctx, cancel := context.WithTimeout(ctx, authIdentityTimeout)
	defer cancel()

	endpoints := maintenanceEndpoints(ts)
	membership, err := c.Members(ctx)
	if err != nil {
		return fmt.Errorf("reading etcd membership before enabling authorization: %w", err)
	}
	if membership == nil || membership.Header == nil || membership.Header.ClusterId == 0 {
		return fmt.Errorf("etcd membership returned no cluster ID before enabling authorization")
	}
	if membership.Header.ClusterId != clusterID {
		return fmt.Errorf("etcd cluster ID changed before enabling authorization")
	}
	if len(endpoints) == 0 || len(membership.Members) != len(endpoints) {
		return fmt.Errorf(
			"cannot verify etcd membership before enabling authorization: got %d members for %d replicas",
			len(membership.Members),
			len(endpoints),
		)
	}
	unverified := make(map[uint64]bool, len(endpoints))
	for _, member := range membership.Members {
		if member == nil || member.ID == 0 || unverified[member.ID] {
			return fmt.Errorf(
				"cannot verify etcd membership before enabling authorization: invalid member ID",
			)
		}
		unverified[member.ID] = true
	}

	for _, endpoint := range endpoints {
		status, err := c.Status(ctx, endpoint)
		if err != nil {
			return fmt.Errorf(
				"reading etcd member %s status before enabling authorization: %w",
				endpoint,
				err,
			)
		}
		if status == nil || status.Header == nil ||
			status.Header.ClusterId != membership.Header.ClusterId ||
			!unverified[status.Header.MemberId] {
			return fmt.Errorf(
				"etcd member %s did not identify a distinct member of the expected cluster",
				endpoint,
			)
		}
		delete(unverified, status.Header.MemberId)
		if !supportsEtcdAuthVersion(status.Version) {
			return fmt.Errorf(
				"%w %q on member %s; managed authorization requires stable etcd 3.5.33+, 3.6.14+, or 3.7.1+ in those release series",
				errUnsupportedEtcdAuthVersion,
				status.Version,
				endpoint,
			)
		}
	}
	return nil
}

func supportsEtcdAuthVersion(raw string) bool {
	v, err := version.ParseSemantic(raw)
	if err != nil || v.Major() != 3 || v.PreRelease() != "" {
		return false
	}

	// CVE-2026-73499 was fixed at different patch levels in each release series.
	switch v.Minor() {
	case 5:
		return v.Patch() >= 33
	case 6:
		return v.Patch() >= 14
	case 7:
		return v.Patch() >= 1
	default:
		return false
	}
}
