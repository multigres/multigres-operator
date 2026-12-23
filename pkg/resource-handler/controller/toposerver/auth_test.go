package toposerver

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.etcd.io/etcd/api/v3/authpb"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type fakeEtcdAuth struct {
	enabled        bool
	users          map[string][]string
	roles          map[string][]*authpb.Permission
	mutations      []string
	failGrant      bool
	failRoleDelete bool
	failRoles      map[string]bool
	blockRoles     map[string]bool
	// clusterID is the etcd cluster ID reported in response headers.
	clusterID uint64
	// revision is the auth revision, which every change but enabling raises.
	revision           uint64
	roleGets, userGets int
	// userDeleteDelay makes each UserDelete wait, or fail when its context ends first.
	userDeleteDelay time.Duration
	// roleGetDelay makes each RoleGet take that long.
	roleGetDelay time.Duration
	// lostGrants names roles whose permission grants apply but report a timeout.
	lostGrants map[string]bool
	// onGrant runs after each accepted permission grant.
	onGrant func(role string)
}

func (f *fakeEtcdAuth) UserDelete(
	ctx context.Context,
	name string,
) (*clientv3.AuthUserDeleteResponse, error) {
	if f.userDeleteDelay > 0 {
		select {
		case <-time.After(f.userDeleteDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if _, ok := f.users[name]; !ok {
		return nil, rpctypes.ErrUserNotFound
	}
	f.mutate("delete-user:" + name)
	delete(f.users, name)
	return &clientv3.AuthUserDeleteResponse{}, nil
}

func (f *fakeEtcdAuth) RoleDelete(
	_ context.Context,
	name string,
) (*clientv3.AuthRoleDeleteResponse, error) {
	if f.failRoleDelete {
		return nil, errors.New("role deletion interrupted")
	}
	if _, ok := f.roles[name]; !ok {
		return nil, rpctypes.ErrRoleNotFound
	}
	f.mutate("delete-role:" + name)
	delete(f.roles, name)
	return &clientv3.AuthRoleDeleteResponse{}, nil
}

func newFakeEtcdAuth() *fakeEtcdAuth {
	return &fakeEtcdAuth{users: map[string][]string{}, roles: map[string][]*authpb.Permission{}}
}

func (f *fakeEtcdAuth) UserList(context.Context) (*clientv3.AuthUserListResponse, error) {
	return &clientv3.AuthUserListResponse{Users: slices.Sorted(maps.Keys(f.users))}, nil
}

func (f *fakeEtcdAuth) AuthStatus(context.Context) (*clientv3.AuthStatusResponse, error) {
	return &clientv3.AuthStatusResponse{
		Enabled: f.enabled,
		Header:  &etcdserverpb.ResponseHeader{ClusterId: f.clusterID},

		AuthRevision: f.revision,
	}, nil
}

func (f *fakeEtcdAuth) mutate(change string) {
	f.mutations = append(f.mutations, change)
	f.revision++
}

func (f *fakeEtcdAuth) AuthEnable(context.Context) (*clientv3.AuthEnableResponse, error) {
	if !slices.Contains(f.users["root"], "root") ||
		!slices.Contains(f.users[operatorEtcdUsername], "root") {
		return nil, errors.New("missing administration identity")
	}
	f.mutations = append(f.mutations, "enable")
	f.enabled = true
	return &clientv3.AuthEnableResponse{}, nil
}

func (f *fakeEtcdAuth) UserGet(
	_ context.Context,
	user string,
) (*clientv3.AuthUserGetResponse, error) {
	f.userGets++
	roles, ok := f.users[user]
	if !ok {
		return nil, rpctypes.ErrUserNotFound
	}
	return &clientv3.AuthUserGetResponse{Roles: slices.Clone(roles)}, nil
}

func (f *fakeEtcdAuth) UserAddWithOptions(
	_ context.Context,
	user,
	password string,
	options *clientv3.UserAddOptions,
) (*clientv3.AuthUserAddResponse, error) {
	if password != "" || !options.NoPassword {
		return nil, errors.New("expected certificate-only user")
	}
	f.mutate("user:" + user)
	f.users[user] = nil
	return &clientv3.AuthUserAddResponse{}, nil
}

func (f *fakeEtcdAuth) UserGrantRole(
	_ context.Context,
	user,
	role string,
) (*clientv3.AuthUserGrantRoleResponse, error) {
	f.mutate("user-role:" + user + ":" + role)
	f.users[user] = append(f.users[user], role)
	return &clientv3.AuthUserGrantRoleResponse{}, nil
}

func (f *fakeEtcdAuth) UserRevokeRole(
	_ context.Context,
	user,
	role string,
) (*clientv3.AuthUserRevokeRoleResponse, error) {
	f.mutate("revoke-role:" + user + ":" + role)
	f.users[user] = slices.DeleteFunc(f.users[user], func(s string) bool { return s == role })
	return &clientv3.AuthUserRevokeRoleResponse{}, nil
}

func (f *fakeEtcdAuth) RoleGet(
	ctx context.Context,
	role string,
) (*clientv3.AuthRoleGetResponse, error) {
	f.roleGets++
	time.Sleep(f.roleGetDelay)
	if f.blockRoles[role] {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	permissions, ok := f.roles[role]
	if !ok {
		return nil, rpctypes.ErrRoleNotFound
	}
	return &clientv3.AuthRoleGetResponse{Perm: slices.Clone(permissions)}, nil
}

func (f *fakeEtcdAuth) RoleAdd(
	_ context.Context,
	role string,
) (*clientv3.AuthRoleAddResponse, error) {
	f.mutate("role:" + role)
	f.roles[role] = nil
	return &clientv3.AuthRoleAddResponse{}, nil
}

func (f *fakeEtcdAuth) RoleGrantPermission(
	_ context.Context,
	role,
	key,
	end string,
	permission clientv3.PermissionType,
) (*clientv3.AuthRoleGrantPermissionResponse, error) {
	if f.failGrant || f.failRoles[role] {
		return nil, rpctypes.ErrPermissionDenied
	}
	f.mutate("permission:" + role + ":" + key)
	f.roles[role] = slices.DeleteFunc(f.roles[role], func(p *authpb.Permission) bool {
		return string(p.Key) == key && string(p.RangeEnd) == end
	})
	f.roles[role] = append(f.roles[role], &authpb.Permission{
		Key: []byte(key), RangeEnd: []byte(end), PermType: authpb.Permission_Type(permission),
	})
	if f.onGrant != nil {
		f.onGrant(role)
	}
	if f.lostGrants[role] {
		return nil, rpctypes.ErrTimeout
	}
	return &clientv3.AuthRoleGrantPermissionResponse{}, nil
}

func (f *fakeEtcdAuth) RoleRevokePermission(
	_ context.Context,
	role,
	key,
	end string,
) (*clientv3.AuthRoleRevokePermissionResponse, error) {
	f.mutate("revoke-permission:" + role + ":" + key)
	f.roles[role] = slices.DeleteFunc(f.roles[role], func(p *authpb.Permission) bool {
		return string(p.Key) == key && string(p.RangeEnd) == end
	})
	return &clientv3.AuthRoleRevokePermissionResponse{}, nil
}

func TestEtcdPrefixPermissionExcludesSiblingRoots(t *testing.T) {
	p := etcdPrefixPermission("/clusters/a/")
	for key, want := range map[string]bool{
		"/clusters/a/global/key":  true,
		"/clusters/ab/global/key": false,
		"/clusters/a-other/key":   false,
	} {
		if got := key >= p.Key && key < p.RangeEnd; got != want {
			t.Errorf("permission includes %q = %t, want %t", key, got, want)
		}
	}
}

func TestReconcileEtcdAuthBootstrapsThenIsIdempotent(t *testing.T) {
	c := newFakeEtcdAuth()
	p := etcdPrefixPermission("/clusters/a/")
	desired := []etcdIdentityGrant{{
		Name:        "cluster-a",
		Permissions: []etcdPermission{p},
	}}
	if _, err := reconcileEtcdAuth(t.Context(), c, desired, nil, authPassOptions{}); err != nil {
		t.Fatal(err)
	}
	if !c.enabled || c.mutations[len(c.mutations)-1] != "enable" {
		t.Fatalf("auth must be enabled last: %v", c.mutations)
	}
	if diff := cmp.Diff([]string{"cluster-a"}, c.users["cluster-a"]); diff != "" {
		t.Fatal(diff)
	}
	if len(c.roles["cluster-a"]) != 1 {
		t.Fatal("desired permissions missing before auth enabled")
	}
	c.mutations, c.roleGets = nil, 0
	if _, err := reconcileEtcdAuth(t.Context(), c, desired, nil, authPassOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(c.mutations) != 0 {
		t.Fatalf("unchanged auth reconcile mutated state: %v", c.mutations)
	}
	if c.roleGets != 2 {
		t.Fatalf("RoleGet calls = %d, want one for root and one for cluster-a", c.roleGets)
	}
}

// A caller's "disabled" status can be stale when another operator instance
// enabled auth in between. The reset must then delete nothing.
func TestReconcileEtcdAuthRefusesResetOnceAuthIsEnabled(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	c.users = map[string][]string{
		"root": {"root"}, operatorEtcdUsername: {"root"}, "cluster-a": {"cluster-a"},
	}
	_, err := reconcileEtcdAuth(
		t.Context(), c, []etcdIdentityGrant{prefixGrant("cluster-a", nil, "/clusters/a/")}, nil,
		authPassOptions{status: &clientv3.AuthStatusResponse{Enabled: false}},
	)
	if err == nil {
		t.Fatal("expected the reset to refuse once auth is enabled")
	}
	for _, mutation := range c.mutations {
		if strings.HasPrefix(mutation, "delete-") {
			t.Errorf("reset deleted %q after auth was enabled", mutation)
		}
	}
}

// Resetting many users must not run out of the time meant for one identity.
func TestReconcileEtcdAuthBoundsEachResetDelete(t *testing.T) {
	c := newFakeEtcdAuth()
	c.userDeleteDelay = 40 * time.Millisecond
	previous := []string{"a", "b", "c", "d"}
	for _, name := range previous {
		c.users[name] = []string{name}
	}
	if _, err := reconcileEtcdAuth(t.Context(), c, nil, previous, authPassOptions{
		identityTimeout: 100 * time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}
	if !c.enabled {
		t.Fatal("auth was not enabled")
	}
}

func TestReconcileEtcdAuthStopsOnCancelledContext(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result, err := reconcileEtcdAuth(ctx, c, []etcdIdentityGrant{
		prefixGrant("a", nil, "/a/"),
		prefixGrant("b", nil, "/b/"),
	}, []string{"stale"}, authPassOptions{continueOnError: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("reconcileEtcdAuth() error = %v, want context.Canceled", err)
	}
	if len(result.failed) != 0 {
		t.Fatalf("identities attempted after cancellation: %v", result.failed)
	}
}

func TestReconcileEtcdAuthFailureNeverEnablesOrDisables(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := map[bool]string{false: "bootstrap", true: "already enabled"}[enabled]
		t.Run(name, func(t *testing.T) {
			c := newFakeEtcdAuth()
			c.enabled, c.failGrant = enabled, true
			p := etcdPrefixPermission("/clusters/a/")
			if _, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{{
				Name: "a", Permissions: []etcdPermission{p},
			}}, nil, authPassOptions{}); err == nil {
				t.Fatal("expected permission failure")
			}
			if c.enabled != enabled || slices.Contains(c.mutations, "enable") {
				t.Fatalf("failure changed auth state: %v", c.mutations)
			}
		})
	}
}

func TestReconcileEtcdAuthReplacesStaleGrants(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	c.users["a"] = []string{"previous", "root"}
	c.roles["a"] = []*authpb.Permission{{
		Key: []byte("/old/"), RangeEnd: []byte("/old0"), PermType: authpb.READWRITE,
	}}
	p := etcdPrefixPermission("/clusters/a/")
	if _, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{{
		Name: "a", Permissions: []etcdPermission{p},
	}}, nil, authPassOptions{}); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff([]string{"a"}, c.users["a"]); diff != "" {
		t.Fatal(diff)
	}
	if len(c.roles["a"]) != 1 || string(c.roles["a"][0].Key) != p.Key {
		t.Fatalf("stale permission retained: %v", c.roles["a"])
	}
	if slices.Contains(c.mutations, "enable") {
		t.Fatal("already-enabled auth was enabled again")
	}
}

func TestGrantEtcdPermissionsUpgradesType(t *testing.T) {
	c := newFakeEtcdAuth()
	c.roles["a"] = []*authpb.Permission{{
		Key: []byte("/clusters/a/"), RangeEnd: []byte("/clusters/a0"), PermType: authpb.READ,
	}}
	desired := etcdIdentityGrant{Name: "a", Permissions: []etcdPermission{{
		Key: "/clusters/a/", RangeEnd: "/clusters/a0", Type: authpb.READWRITE,
	}}}

	if _, err := grantEtcdPermissions(t.Context(), c, desired, c.roles["a"]); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff([]string{"permission:a:/clusters/a/"}, c.mutations); diff != "" {
		t.Fatalf("permission type change mutations (-want +got):\n%s", diff)
	}
	if got := c.roles["a"]; len(got) != 1 || got[0].PermType != authpb.READWRITE {
		t.Fatalf("permission was not upgraded: %+v", got)
	}

	c.mutations = nil
	if _, err := grantEtcdPermissions(t.Context(), c, desired, c.roles["a"]); err != nil {
		t.Fatal(err)
	}
	if len(c.mutations) != 0 {
		t.Fatalf("unchanged permissions mutated state: %v", c.mutations)
	}
}

// A removal that cannot be confirmed must not hold back new ranges or the fix
// to a user holding someone else's role.
func TestReconcileEtcdAuthGrantsBeforeConfirmingRemoval(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	c.users["a"] = []string{"a", "root"}
	c.roles["a"] = oldRange()
	var atConfirm []string
	result, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{
		prefixGrant("a", nil, "/new/"),
	}, nil, authPassOptions{
		continueOnError: true,
		confirmRangeRemoval: func(context.Context, etcdIdentityGrant) error {
			atConfirm = slices.Clone(c.mutations)
			return errors.New("not confirmed")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.failed["a"] == nil {
		t.Error("the unconfirmed removal was not reported")
	}
	for _, want := range []string{"permission:a:/new/", "revoke-role:a:root"} {
		if !slices.Contains(atConfirm, want) {
			t.Errorf("mutations before the confirmation = %v, want %q", atConfirm, want)
		}
	}
	if len(c.roles["a"]) != 2 {
		t.Errorf("role ranges = %v, want the new one and the unconfirmed one", c.roles["a"])
	}
}

// Binding a user to a role gives it every range the role holds, so one not
// bound yet waits until the obsolete ranges are gone.
func TestReconcileEtcdAuthBindsNoUserToObsoleteRanges(t *testing.T) {
	for name, roles := range map[string][]string{
		"new user":                  nil,
		"existing user, other role": {"root"},
	} {
		t.Run(name, func(t *testing.T) {
			c := newFakeEtcdAuth()
			c.enabled = true
			if roles != nil {
				c.users["a"] = slices.Clone(roles)
			}
			c.roles["a"] = oldRange()
			confirmed := errors.New("not confirmed")
			pass := func() authPassResult {
				t.Helper()
				result, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{
					prefixGrant("a", nil, "/new/"),
				}, nil, authPassOptions{
					continueOnError: true,
					confirmRangeRemoval: func(context.Context, etcdIdentityGrant) error {
						return confirmed
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			if result := pass(); result.failed["a"] == nil {
				t.Error("the unconfirmed removal was not reported")
			}
			if len(c.users["a"]) != 0 {
				t.Errorf("user holds roles %v while its role has an obsolete range", c.users["a"])
			}

			confirmed, c.mutations = nil, nil
			if result := pass(); len(result.failed) != 0 {
				t.Fatalf("failed identities = %v", result.failed)
			}
			revoked := slices.Index(c.mutations, "revoke-permission:a:/old/")
			bound := slices.Index(c.mutations, "user-role:a:a")
			if revoked < 0 || bound < revoked {
				t.Errorf("mutations = %v, want the range revoked before the user is bound",
					c.mutations)
			}
			if diff := cmp.Diff([]string{"a"}, c.users["a"]); diff != "" {
				t.Errorf("user roles (-want +got):\n%s", diff)
			}
		})
	}
}

func oldRange() []*authpb.Permission {
	return []*authpb.Permission{{
		Key: []byte("/old/"), RangeEnd: []byte("/old0"), PermType: authpb.READWRITE,
	}}
}

func TestReconcileEtcdAuthRejectsAdministratorIdentities(t *testing.T) {
	for _, name := range []string{"root", operatorEtcdUsername} {
		for _, enabled := range []bool{false, true} {
			t.Run(name+map[bool]string{false: " bootstrap", true: " active"}[enabled],
				func(t *testing.T) {
					c := newFakeEtcdAuth()
					c.enabled = enabled
					result, err := reconcileEtcdAuth(t.Context(), c, []etcdIdentityGrant{
						prefixGrant(name, nil, "/clusters/a/"),
						prefixGrant("z", nil, "/clusters/z/"),
					}, nil, authPassOptions{continueOnError: true})
					if enabled && (err != nil || result.failed[name] == nil) {
						t.Errorf("result = %+v, error = %v, want %q failed", result, err, name)
					}
					if !enabled && (err == nil || c.enabled) {
						t.Errorf("activation went ahead with identity %q: %v", name, err)
					}
					if diff := cmp.Diff([]string{"root"}, c.users[name]); diff != "" {
						t.Errorf("administrator roles (-want +got):\n%s", diff)
					}
					if len(c.roles[name]) != 0 {
						t.Errorf("role %q was given ranges %v", name, c.roles[name])
					}
					if _, granted := c.users["z"]; granted != enabled {
						t.Errorf("other identity granted = %t, want %t", granted, enabled)
					}
				})
		}
	}
}

func TestReconcileEtcdAuthNeverPrunesAdministrators(t *testing.T) {
	c := newFakeEtcdAuth()
	c.enabled = true
	if _, err := reconcileEtcdAuth(
		t.Context(), c, nil, []string{"root", operatorEtcdUsername}, authPassOptions{},
	); err != nil {
		t.Fatal(err)
	}
	for _, user := range []string{"root", operatorEtcdUsername} {
		if _, ok := c.users[user]; !ok {
			t.Errorf("administrator user %q was removed", user)
		}
	}
	if _, ok := c.roles["root"]; !ok {
		t.Error("root role was removed")
	}
	for _, mutation := range c.mutations {
		if strings.HasPrefix(mutation, "delete-") {
			t.Errorf("unexpected mutation %q", mutation)
		}
	}
}
