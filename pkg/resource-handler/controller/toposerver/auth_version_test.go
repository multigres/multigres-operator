package toposerver

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	api "github.com/multigres/multigres-operator/api/v1alpha1"
)

func TestSupportsEtcdAuthVersion(t *testing.T) {
	for raw, want := range map[string]bool{
		"":                 false,
		"custom":           false,
		"3.4.99":           false,
		"3.5.32":           false,
		"3.5.33":           true,
		"3.6.7":            false,
		"3.6.13":           false,
		"3.6.14":           true,
		"3.6.17-rc.1":      false,
		"v3.6.17+vendor.1": true,
		"3.7.0":            false,
		"3.7.1":            true,
		"3.8.0":            false,
	} {
		t.Run(raw, func(t *testing.T) {
			require.Equal(t, want, supportsEtcdAuthVersion(raw))
		})
	}
}

type authVersionClient struct {
	EtcdMaintenanceClient
	membership        *clientv3.MemberListResponse
	statuses          map[string]*clientv3.StatusResponse
	checked           []string
	failedEndpoint    string
	memberListFailure error
}

func (c *authVersionClient) Members(context.Context) (*clientv3.MemberListResponse, error) {
	return c.membership, c.memberListFailure
}

func (c *authVersionClient) Status(
	_ context.Context,
	endpoint string,
) (*clientv3.StatusResponse, error) {
	c.checked = append(c.checked, endpoint)
	if endpoint == c.failedEndpoint {
		return nil, context.DeadlineExceeded
	}
	return c.statuses[endpoint], nil
}

func TestCheckEtcdAuthVersion(t *testing.T) {
	for _, replicas := range []int32{1, 3} {
		ts, c := authVersionFixture(replicas)
		require.NoError(t, checkEtcdAuthVersion(t.Context(), ts, c, 123))
		require.Equal(t, maintenanceEndpoints(ts), c.checked)
	}

	tests := map[string]struct {
		change      func(*authVersionClient, string)
		wantMessage string
		wantErr     error
	}{
		"one old member during rollout": {
			change:      func(c *authVersionClient, endpoint string) { c.statuses[endpoint].Version = "3.6.13" },
			wantMessage: `unsupported etcd version "3.6.13"`,
			wantErr:     errUnsupportedEtcdAuthVersion,
		},
		"version omitted": {
			change:      func(c *authVersionClient, endpoint string) { c.statuses[endpoint].Version = "" },
			wantMessage: `unsupported etcd version ""`,
			wantErr:     errUnsupportedEtcdAuthVersion,
		},
		"member unreachable": {
			change:      func(c *authVersionClient, endpoint string) { c.failedEndpoint = endpoint },
			wantMessage: "reading etcd member",
			wantErr:     context.DeadlineExceeded,
		},
		"member answers for another cluster": {
			change:      func(c *authVersionClient, endpoint string) { c.statuses[endpoint].Header.ClusterId++ },
			wantMessage: "did not identify a distinct member",
		},
		"membership answers for another cluster": {
			change:      func(c *authVersionClient, _ string) { c.membership.Header.ClusterId++ },
			wantMessage: "cluster ID changed",
		},
		"repeated member": {
			change:      func(c *authVersionClient, endpoint string) { c.statuses[endpoint].Header.MemberId = 1 },
			wantMessage: "did not identify a distinct member",
		},
		"extra registered member": {
			change: func(c *authVersionClient, _ string) {
				c.membership.Members = append(c.membership.Members, &pb.Member{ID: 4})
			},
			wantMessage: "got 4 members for 3 replicas",
		},
		"membership unavailable": {
			change:      func(c *authVersionClient, _ string) { c.memberListFailure = errors.New("unavailable") },
			wantMessage: "reading etcd membership before enabling authorization: unavailable",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ts, c := authVersionFixture(3)
			lastEndpoint := maintenanceEndpoints(ts)[2]
			tc.change(c, lastEndpoint)
			err := checkEtcdAuthVersion(t.Context(), ts, c, 123)
			require.ErrorContains(t, err, tc.wantMessage)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
		})
	}
}

func authVersionFixture(replicas int32) (*api.TopoServer, *authVersionClient) {
	ts := &api.TopoServer{
		ObjectMeta: metav1.ObjectMeta{Name: "topo", Namespace: "test"},
		Spec: api.TopoServerSpec{
			Etcd: &api.EtcdSpec{Replicas: ptr.To(replicas), Image: "registry.example/etcd:custom"},
		},
	}
	return ts, newAuthVersionClient(ts, 123)
}

func newAuthVersionClient(ts *api.TopoServer, clusterID uint64) *authVersionClient {
	c := &authVersionClient{
		membership: &clientv3.MemberListResponse{Header: &pb.ResponseHeader{ClusterId: clusterID}},
		statuses:   map[string]*clientv3.StatusResponse{},
	}
	for i, endpoint := range maintenanceEndpoints(ts) {
		id := uint64(i + 1)
		c.membership.Members = append(c.membership.Members, &pb.Member{ID: id})
		c.statuses[endpoint] = &clientv3.StatusResponse{
			Header:  &pb.ResponseHeader{ClusterId: clusterID, MemberId: id},
			Version: "3.6.17",
		}
	}
	return c
}
