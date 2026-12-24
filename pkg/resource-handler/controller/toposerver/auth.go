package toposerver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/authpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	multigresv1alpha1 "github.com/multigres/multigres-operator/api/v1alpha1"
	"github.com/multigres/multigres-operator/pkg/ownership"
)

const operatorEtcdUsername = "multigres-operator"

func isEtcdAdministrator(user string) bool {
	return user == "root" || user == operatorEtcdUsername
}

const (
	// authIdentityTimeout bounds the etcd calls for one identity, so a slow
	// identity cannot consume the time of those after it.
	authIdentityTimeout = 10 * time.Second
	// authPassTimeout bounds the whole pass, including the etcd connection.
	authPassTimeout = 5 * time.Minute
	// maxReportedFailures caps the failures named in a condition message.
	maxReportedFailures = 3
)

type etcdAuthClient interface {
	AuthStatus(context.Context) (*clientv3.AuthStatusResponse, error)
	AuthEnable(context.Context) (*clientv3.AuthEnableResponse, error)
	UserList(context.Context) (*clientv3.AuthUserListResponse, error)
	UserGet(context.Context, string) (*clientv3.AuthUserGetResponse, error)
	UserDelete(context.Context, string) (*clientv3.AuthUserDeleteResponse, error)
	UserAddWithOptions(
		context.Context,
		string,
		string,
		*clientv3.UserAddOptions,
	) (*clientv3.AuthUserAddResponse, error)
	UserGrantRole(context.Context, string, string) (*clientv3.AuthUserGrantRoleResponse, error)
	UserRevokeRole(context.Context, string, string) (*clientv3.AuthUserRevokeRoleResponse, error)
	RoleGet(context.Context, string) (*clientv3.AuthRoleGetResponse, error)
	RoleDelete(context.Context, string) (*clientv3.AuthRoleDeleteResponse, error)
	RoleAdd(context.Context, string) (*clientv3.AuthRoleAddResponse, error)
	RoleGrantPermission(
		context.Context,
		string,
		string,
		string,
		clientv3.PermissionType,
	) (*clientv3.AuthRoleGrantPermissionResponse, error)
	RoleRevokePermission(
		context.Context,
		string,
		string,
		string,
	) (*clientv3.AuthRoleRevokePermissionResponse, error)
}

// countingAuthClient counts the writes that raise etcd's auth revision, so a
// pass can tell its own changes from someone else's. etcd raises the revision by
// one for each change it accepts and not at all for one it rejects. Granting a
// role the user already holds succeeds without raising it, so callers read the
// user first.
type countingAuthClient struct {
	etcdAuthClient
	acknowledged uint64
	// unknown is set once a write failed in a way that may still have applied.
	unknown bool
}

func countWrite[T any](c *countingAuthClient, response T, err error) (T, error) {
	switch {
	case err == nil:
		c.acknowledged++
	case !rejectedByEtcd(err):
		c.unknown = true
	}
	return response, err
}

// rejectedByEtcd reports whether err is etcd's own refusal of a request, as
// opposed to a timeout or a lost connection.
func rejectedByEtcd(err error) bool {
	var etcdErr rpctypes.EtcdError
	if !errors.As(err, &etcdErr) {
		return false
	}
	switch etcdErr.Code() {
	case codes.FailedPrecondition, codes.InvalidArgument, codes.PermissionDenied:
		return true
	default:
		return false
	}
}

func (c *countingAuthClient) UserDelete(
	ctx context.Context, user string,
) (*clientv3.AuthUserDeleteResponse, error) {
	response, err := c.etcdAuthClient.UserDelete(ctx, user)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) UserAddWithOptions(
	ctx context.Context, user, password string, options *clientv3.UserAddOptions,
) (*clientv3.AuthUserAddResponse, error) {
	response, err := c.etcdAuthClient.UserAddWithOptions(ctx, user, password, options)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) UserGrantRole(
	ctx context.Context, user, role string,
) (*clientv3.AuthUserGrantRoleResponse, error) {
	response, err := c.etcdAuthClient.UserGrantRole(ctx, user, role)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) UserRevokeRole(
	ctx context.Context, user, role string,
) (*clientv3.AuthUserRevokeRoleResponse, error) {
	response, err := c.etcdAuthClient.UserRevokeRole(ctx, user, role)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) RoleDelete(
	ctx context.Context, role string,
) (*clientv3.AuthRoleDeleteResponse, error) {
	response, err := c.etcdAuthClient.RoleDelete(ctx, role)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) RoleAdd(
	ctx context.Context, role string,
) (*clientv3.AuthRoleAddResponse, error) {
	response, err := c.etcdAuthClient.RoleAdd(ctx, role)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) RoleGrantPermission(
	ctx context.Context, role, key, rangeEnd string, permission clientv3.PermissionType,
) (*clientv3.AuthRoleGrantPermissionResponse, error) {
	response, err := c.etcdAuthClient.RoleGrantPermission(ctx, role, key, rangeEnd, permission)
	return countWrite(c, response, err)
}

func (c *countingAuthClient) RoleRevokePermission(
	ctx context.Context, role, key, rangeEnd string,
) (*clientv3.AuthRoleRevokePermissionResponse, error) {
	response, err := c.etcdAuthClient.RoleRevokePermission(ctx, role, key, rangeEnd)
	return countWrite(c, response, err)
}

type etcdPermission struct {
	Key      string
	RangeEnd string
	Type     authpb.Permission_Type
}

// etcdPrefixPermission grants read-write access to descendants of prefix, which
// must end in the "/" delimiter so that /clusters/a/ excludes /clusters/ab.
func etcdPrefixPermission(prefix string) etcdPermission {
	return etcdPermission{
		Key: prefix, RangeEnd: clientv3.GetPrefixRangeEnd(prefix), Type: clientv3.PermReadWrite,
	}
}

// etcdIdentityGrant is the complete set of permissions for one project
// identity. Name is both its etcd user and that user's only role.
type etcdIdentityGrant struct {
	Name        string
	Permissions []etcdPermission
	// Clusters are the clusters that required the identity. Several clusters
	// share one identity when they share a project reference.
	Clusters []client.ObjectKey
}

func (g etcdIdentityGrant) clusterNames() string {
	names := make([]string, 0, len(g.Clusters))
	for _, cluster := range g.Clusters {
		names = append(names, cluster.String())
	}
	return strings.Join(names, ",")
}

// reconcileEtcdIdentities records the plan's desired identities in status, makes
// etcd users and roles match them, removes tracked identities no longer desired,
// and enables auth. Frozen identities stay tracked and untouched in etcd. Once auth
// is active a failing identity no longer stops the others; the failures come
// back as an *identityFailuresError after bookkeeping.
func (r *TopoServerReconciler) reconcileEtcdIdentities(
	ctx context.Context,
	ts *multigresv1alpha1.TopoServer,
	plan topologyAuthPlan,
	auth etcdAuthClient,
	status *clientv3.AuthStatusResponse,
) error {
	desired, frozen := plan.desired, plan.frozen
	previous := slices.DeleteFunc(
		slices.Clone(ts.Status.AuthIdentities),
		func(identity string) bool { return slices.Contains(frozen, identity) },
	)
	current := make([]string, 0, len(desired))
	priorClusters := ts.Status.AuthIdentityClusters
	clusters := maps.Clone(priorClusters)
	if clusters == nil {
		clusters = map[string]string{}
	}
	for _, grant := range desired {
		current = append(current, grant.Name)
		names := grant.clusterNames()
		prior := priorClusters[grant.Name]
		if prior == "" && slices.Contains(previous, grant.Name) {
			continue
		}
		if prior != "" && prior != names {
			// A failed pass may still leave ranges belonging to earlier contributors.
			combined := append(strings.Split(prior, ","), strings.Split(names, ",")...)
			slices.Sort(combined)
			names = strings.Join(slices.Compact(combined), ",")
		}
		clusters[grant.Name] = names
	}
	slices.Sort(current)
	tracked := slices.Concat(previous, current, frozen)
	slices.Sort(tracked)
	tracked = slices.Compact(tracked)
	if err := r.saveAuthIdentities(ctx, ts, tracked, clusters); err != nil {
		return err
	}
	result, err := reconcileEtcdAuth(ctx, auth, desired, previous, authPassOptions{
		continueOnError: ts.Status.AuthEnabled,
		identityTimeout: authIdentityTimeout,
		status:          status,
		untrustedRoles:  plan.untrusted,
		verified:        r.authVerified,
		server:          client.ObjectKeyFromObject(ts),
		uid:             ts.UID,
		beforeEnable: func(ctx context.Context) error {
			return r.saveAuthActivation(ctx, ts, false, etcdAuthClusterID(status))
		},
		confirmRangeRemoval: func(ctx context.Context, grant etcdIdentityGrant) error {
			recorded := priorClusters[grant.Name]
			if recorded == "" && slices.Contains(previous, grant.Name) {
				return fmt.Errorf(
					"cannot confirm range removal for %q: identity has no recorded cluster",
					grant.Name,
				)
			}
			return r.confirmRangeRemoval(ctx, ts, grant, recorded)
		},
	})
	if err != nil {
		return err
	}
	remaining := slices.Concat(current, result.undeleted, frozen)
	slices.Sort(remaining)
	remaining = slices.Compact(remaining)
	for _, grant := range desired {
		if _, failed := result.failed[grant.Name]; !failed {
			clusters[grant.Name] = grant.clusterNames()
		}
	}
	for identity := range clusters {
		if !slices.Contains(remaining, identity) {
			delete(clusters, identity)
		}
	}
	if err := r.saveAuthIdentities(ctx, ts, remaining, clusters); err != nil {
		return err
	}
	if len(result.failed) > 0 {
		return &identityFailuresError{
			total:  len(desired) + len(result.undeleted),
			failed: result.failed,
		}
	}
	return nil
}

func (r *TopoServerReconciler) saveAuthActivation(
	ctx context.Context,
	ts *multigresv1alpha1.TopoServer,
	enabled bool,
	bootstrapClusterID string,
) error {
	if ts.Status.AuthEnabled == enabled && ts.Status.AuthBootstrapClusterID == bootstrapClusterID {
		return nil
	}
	patch := ts.DeepCopy()
	patch.Status.AuthEnabled = enabled
	patch.Status.AuthBootstrapClusterID = bootstrapClusterID
	if err := r.Status().Patch(
		ctx, patch, client.MergeFromWithOptions(ts, client.MergeFromWithOptimisticLock{}),
		client.FieldOwner(ownership.ManagerTopoServer),
	); err != nil {
		return fmt.Errorf("recording etcd activation state: %w", err)
	}
	ts.ResourceVersion = patch.ResourceVersion
	ts.Status.AuthEnabled = enabled
	ts.Status.AuthBootstrapClusterID = bootstrapClusterID
	return nil
}

// identityFailuresError reports identities left unreconciled in an
// already-activated server.
type identityFailuresError struct {
	total  int
	failed map[string]error
}

func (e *identityFailuresError) Error() string {
	names := slices.Sorted(maps.Keys(e.failed))
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s: %v", name, e.failed[name]))
	}
	return fmt.Sprintf(
		"%d of %d etcd identities failed to reconcile: %s",
		len(names), e.total, cappedList(parts, "; "),
	)
}

// cappedList joins the first maxReportedFailures parts and counts the rest.
func cappedList(parts []string, separator string) string {
	shown := parts[:min(len(parts), maxReportedFailures)]
	list := strings.Join(shown, separator)
	if more := len(parts) - len(shown); more > 0 {
		list += fmt.Sprintf(" (and %d more)", more)
	}
	return list
}

func (r *TopoServerReconciler) saveAuthIdentities(
	ctx context.Context,
	ts *multigresv1alpha1.TopoServer,
	identities []string,
	clusters map[string]string,
) error {
	if len(clusters) == 0 {
		clusters = nil
	}
	if slices.Equal(ts.Status.AuthIdentities, identities) &&
		maps.Equal(ts.Status.AuthIdentityClusters, clusters) {
		return nil
	}
	before := ts.DeepCopy()
	patch := ts.DeepCopy()
	patch.Status.AuthIdentities = slices.Clone(identities)
	patch.Status.AuthIdentityClusters = maps.Clone(clusters)
	if err := r.Status().Patch(
		ctx,
		patch,
		client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}),
		client.FieldOwner(ownership.ManagerTopoServer),
	); err != nil {
		return fmt.Errorf("recording managed etcd identities: %w", err)
	}
	ts.ResourceVersion = patch.ResourceVersion
	ts.Status.AuthIdentities = slices.Clone(identities)
	ts.Status.AuthIdentityClusters = maps.Clone(clusters)
	return nil
}

// authPassOptions tunes one reconcileEtcdAuth pass.
type authPassOptions struct {
	// continueOnError keeps reconciling the remaining identities after one
	// fails, which is only safe once etcd has auth enabled.
	continueOnError bool
	// identityTimeout bounds the etcd calls for each identity, and separately
	// each bootstrap step (the status read, the user list and each reset
	// delete). Zero means none.
	identityTimeout time.Duration
	status          *clientv3.AuthStatusResponse
	// untrustedRoles are deleted before activation, so that no range they hold
	// reaches an identity.
	untrustedRoles []string
	// verified lets the pass skip identities it already reconciled with the
	// same grant. Nil disables skipping.
	verified            *authVerifyCache
	server              types.NamespacedName
	uid                 types.UID
	beforeEnable        func(context.Context) error
	confirmRangeRemoval func(context.Context, etcdIdentityGrant) error
}

type authPassResult struct {
	// failed holds desired identities that did not reconcile.
	failed map[string]error
	// undeleted holds stale identities whose removal failed.
	undeleted []string
}

func (o authPassOptions) run(ctx context.Context, f func(context.Context) error) error {
	if o.identityTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, o.identityTimeout)
		defer cancel()
	}
	return f(ctx)
}

// caches reports whether a pass that started at status may cache what it
// verifies. While auth is off anyone can change users and roles.
func (o authPassOptions) caches(status *clientv3.AuthStatusResponse) bool {
	return o.verified != nil && status.Enabled && status.Header != nil &&
		status.Header.ClusterId != 0
}

// recordVerified caches what a pass verified and moves the server's entries to
// the auth revision the pass ended at. It does so only when the pass's own
// writes account for every revision since start. Anything else means that etcd
// may hold a change the pass did not see, so all entries are dropped.
func (o authPassOptions) recordVerified(
	ctx context.Context,
	c *countingAuthClient,
	start *clientv3.AuthStatusResponse,
	verified map[string]grantFingerprint,
) {
	if !o.caches(start) || (len(verified) == 0 && c.acknowledged == 0 && !c.unknown) {
		return
	}
	// A failed read only costs the next pass a full verification.
	if c.unknown || o.run(ctx, func(ctx context.Context) error {
		end, err := readEtcdAuthStatus(ctx, c)
		if err != nil {
			return err
		}
		if !end.Enabled || etcdAuthClusterID(end) != etcdAuthClusterID(start) ||
			end.AuthRevision != start.AuthRevision+c.acknowledged {
			return errors.New("etcd auth changed outside this pass")
		}
		return nil
	}) != nil {
		o.verified.evict(o.server)
		return
	}
	o.verified.advance(o.uid, start.AuthRevision+c.acknowledged)
	for identity, fingerprint := range verified {
		o.verified.record(o.uid, identity, fingerprint)
	}
}

// outOfTime reports whether the pass may run out of time before it finishes one
// more identity and the status read that lets it keep its progress. Stopping
// first also keeps the pass deadline from cutting off a write, whose outcome
// would then be unknown.
func (o authPassOptions) outOfTime(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && time.Until(deadline) < 2*o.identityTimeout
}

func reconcileEtcdAuth(
	ctx context.Context,
	etcd etcdAuthClient,
	desired []etcdIdentityGrant,
	previous []string,
	opts authPassOptions,
) (authPassResult, error) {
	c := &countingAuthClient{etcdAuthClient: etcd}
	result := authPassResult{failed: map[string]error{}}
	status := opts.status
	if status == nil {
		if err := opts.run(ctx, func(ctx context.Context) error {
			var err error
			status, err = readEtcdAuthStatus(ctx, c)
			return err
		}); err != nil {
			return result, err
		}
	}
	if !status.Enabled {
		if err := resetEtcdBootstrapUsers(ctx, c, desired, previous, opts); err != nil {
			return result, err
		}
	}
	if err := opts.run(ctx, func(ctx context.Context) error {
		if _, err := ensureEtcdRole(ctx, c, "root"); err != nil {
			return err
		}
		for _, username := range []string{"root", operatorEtcdUsername} {
			if err := ensureEtcdUserRole(ctx, c, username, "root", false); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return result, err
	}
	tolerate := opts.continueOnError && status.Enabled
	desiredNames := make(map[string]bool, len(desired))
	for _, grant := range desired {
		desiredNames[grant.Name] = true
	}
	var clusterID uint64
	if status.Header != nil {
		clusterID = status.Header.ClusterId
	}
	opts.verified.sync(
		opts.server, opts.uid, clusterID, status.AuthRevision, status.Enabled, desiredNames,
	)
	verified := map[string]grantFingerprint{}
	pause := func() bool { return opts.caches(status) && opts.outOfTime(ctx) }
	paused := func() (authPassResult, error) {
		opts.recordVerified(ctx, c, status, verified)
		return result, fmt.Errorf(
			"etcd authorization pass is out of time, and the next one continues from here: %w",
			context.DeadlineExceeded,
		)
	}
	for _, grant := range desired {
		if ctx.Err() != nil {
			return result, context.Cause(ctx)
		}
		fingerprint := grant.fingerprint()
		if opts.verified.applied(opts.uid, grant.Name, fingerprint) {
			continue
		}
		if pause() {
			return paused()
		}
		if err := opts.run(ctx, func(ctx context.Context) error {
			return reconcileEtcdIdentity(ctx, c, grant, opts.confirmRangeRemoval)
		}); err != nil {
			opts.verified.forget(opts.uid, grant.Name)
			if !tolerate {
				return result, err
			}
			result.failed[grant.Name] = err
			continue
		}
		verified[grant.Name] = fingerprint
	}
	for _, identity := range previous {
		if identity == "" || isEtcdAdministrator(identity) || desiredNames[identity] {
			continue
		}
		if ctx.Err() != nil {
			return result, context.Cause(ctx)
		}
		if pause() {
			return paused()
		}
		if err := opts.run(ctx, func(ctx context.Context) error {
			return deleteEtcdIdentity(ctx, c, identity)
		}); err != nil {
			if !tolerate {
				return result, err
			}
			result.undeleted = append(result.undeleted, identity)
			result.failed[identity] = err
		}
	}
	opts.recordVerified(ctx, c, status, verified)
	if !status.Enabled {
		if err := opts.run(ctx, func(ctx context.Context) error {
			if opts.beforeEnable != nil {
				if err := opts.beforeEnable(ctx); err != nil {
					return err
				}
			}
			if _, err := c.AuthEnable(ctx); err != nil {
				return fmt.Errorf("enabling etcd auth: %w", err)
			}
			return nil
		}); err != nil {
			return result, err
		}
	}
	return result, nil
}

func resetEtcdBootstrapUsers(
	ctx context.Context,
	c etcdAuthClient,
	desired []etcdIdentityGrant,
	previous []string,
	opts authPassOptions,
) error {
	var users *clientv3.AuthUserListResponse
	if err := opts.run(ctx, func(ctx context.Context) error {
		var err error
		if users, err = c.UserList(ctx); err != nil {
			return fmt.Errorf("listing etcd users before activation: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := checkBootstrapUsers(users.Users, desired, previous); err != nil {
		return err
	}
	// The caller's status may be stale. Another operator instance may have
	// enabled auth since, and deleting users now would remove live identities.
	if err := opts.run(ctx, func(ctx context.Context) error {
		status, err := readEtcdAuthStatus(ctx, c)
		if err != nil {
			return err
		}
		if status.Enabled {
			return errors.New("etcd auth was enabled after activation began; not resetting users")
		}
		return nil
	}); err != nil {
		return err
	}
	// UserGet exposes roles only. Recreate known users to guarantee they are passwordless.
	for _, name := range users.Users {
		if err := opts.run(ctx, func(ctx context.Context) error {
			if _, err := c.UserDelete(ctx, name); err != nil {
				return fmt.Errorf("resetting etcd user %q before activation: %w", name, err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for _, name := range opts.untrustedRoles {
		if err := opts.run(ctx, func(ctx context.Context) error {
			return deleteEtcdIdentity(ctx, c, name)
		}); err != nil {
			return err
		}
	}
	return nil
}

// checkBootstrapUsers fails when etcd has users the operator does not manage.
// Activation would give them whatever roles and password they hold.
func checkBootstrapUsers(users []string, desired []etcdIdentityGrant, recorded []string) error {
	var unknown []string
	for _, name := range users {
		if !isEtcdAdministrator(name) && !slices.Contains(recorded, name) &&
			!slices.ContainsFunc(desired, func(grant etcdIdentityGrant) bool {
				return grant.Name == name
			}) {
			unknown = append(unknown, strconv.Quote(name))
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	return fmt.Errorf(
		"unexpected etcd user %s before activation: delete every user the operator did not create",
		cappedList(unknown, ", "),
	)
}

func readEtcdAuthStatus(
	ctx context.Context,
	c etcdAuthClient,
) (*clientv3.AuthStatusResponse, error) {
	status, err := c.AuthStatus(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading etcd auth status: %w", err)
	}
	return status, nil
}

func etcdAuthClusterID(status *clientv3.AuthStatusResponse) string {
	if status.Header == nil || status.Header.ClusterId == 0 {
		return ""
	}
	return strconv.FormatUint(status.Header.ClusterId, 16)
}

func deleteEtcdIdentity(ctx context.Context, c etcdAuthClient, identity string) error {
	if _, err := c.UserDelete(ctx, identity); err != nil &&
		!errors.Is(err, rpctypes.ErrUserNotFound) {
		return fmt.Errorf("deleting stale etcd user %q: %w", identity, err)
	}
	if _, err := c.RoleDelete(ctx, identity); err != nil &&
		!errors.Is(err, rpctypes.ErrRoleNotFound) {
		return fmt.Errorf("deleting stale etcd role %q: %w", identity, err)
	}
	return nil
}

// ensureEtcdRole creates role if it is missing and returns its permissions.
func ensureEtcdRole(
	ctx context.Context,
	c etcdAuthClient,
	role string,
) ([]*authpb.Permission, error) {
	existing, err := c.RoleGet(ctx, role)
	if err == nil {
		return existing.Perm, nil
	}
	if !errors.Is(err, rpctypes.ErrRoleNotFound) {
		return nil, fmt.Errorf("reading etcd role %q: %w", role, err)
	}
	_, err = c.RoleAdd(ctx, role)
	if errors.Is(err, rpctypes.ErrRoleAlreadyExist) {
		if existing, err = c.RoleGet(ctx, role); err != nil {
			return nil, fmt.Errorf("reading etcd role %q: %w", role, err)
		}
		return existing.Perm, nil
	}
	if err != nil {
		return nil, fmt.Errorf("creating etcd role %q: %w", role, err)
	}
	return nil, nil
}

func ensureEtcdUserRole(
	ctx context.Context,
	c etcdAuthClient,
	user,
	role string,
	exclusive bool,
) error {
	existing, err := c.UserGet(ctx, user)
	if errors.Is(err, rpctypes.ErrUserNotFound) {
		_, err = c.UserAddWithOptions(ctx, user, "", &clientv3.UserAddOptions{NoPassword: true})
		if err != nil && !errors.Is(err, rpctypes.ErrUserAlreadyExist) {
			return fmt.Errorf("creating etcd user %q: %w", user, err)
		}
		existing, err = c.UserGet(ctx, user)
	}
	if err != nil {
		return fmt.Errorf("reading etcd user %q: %w", user, err)
	}
	if !slices.Contains(existing.Roles, role) {
		if _, err := c.UserGrantRole(ctx, user, role); err != nil {
			return fmt.Errorf("granting etcd role %q to %q: %w", role, user, err)
		}
	}
	if exclusive {
		return revokeOtherEtcdRoles(ctx, c, user, role, existing.Roles)
	}
	return nil
}

// revokeOtherEtcdRoles revokes every one of held but role from user.
func revokeOtherEtcdRoles(
	ctx context.Context,
	c etcdAuthClient,
	user,
	role string,
	held []string,
) error {
	for _, previous := range held {
		if previous != role {
			if _, err := c.UserRevokeRole(ctx, user, previous); err != nil {
				return fmt.Errorf("revoking etcd role %q from %q: %w", previous, user, err)
			}
		}
	}
	return nil
}

// etcdRange identifies a permission by its key range. etcd keeps at most one
// permission per range in a role.
type etcdRange struct{ key, rangeEnd string }

// reconcileEtcdIdentity makes grant's user hold only grant's role, and that
// role hold exactly grant's permissions. New ranges and the user's role come
// before confirmRangeRemoval, so a removal that cannot be confirmed blocks
// neither. A user not yet bound to a role with obsolete ranges is bound only
// once they are revoked, so it never gains them.
func reconcileEtcdIdentity(
	ctx context.Context,
	c etcdAuthClient,
	grant etcdIdentityGrant,
	confirmRangeRemoval func(context.Context, etcdIdentityGrant) error,
) error {
	if isEtcdAdministrator(grant.Name) {
		return fmt.Errorf("refusing to manage etcd administrator %q as an identity", grant.Name)
	}
	existing, err := ensureEtcdRole(ctx, c, grant.Name)
	if err != nil {
		return err
	}
	obsolete, err := grantEtcdPermissions(ctx, c, grant, existing)
	if err != nil {
		return err
	}
	if len(obsolete) == 0 {
		return ensureEtcdUserRole(ctx, c, grant.Name, grant.Name, true)
	}
	user, err := c.UserGet(ctx, grant.Name)
	if err != nil && !errors.Is(err, rpctypes.ErrUserNotFound) {
		return fmt.Errorf("reading etcd user %q: %w", grant.Name, err)
	}
	bound := false
	if err == nil {
		bound = slices.Contains(user.Roles, grant.Name)
		if err := revokeOtherEtcdRoles(ctx, c, grant.Name, grant.Name, user.Roles); err != nil {
			return err
		}
	}
	if confirmRangeRemoval != nil {
		if err := confirmRangeRemoval(ctx, grant); err != nil {
			return err
		}
	}
	for _, permission := range obsolete {
		if _, err := c.RoleRevokePermission(
			ctx,
			grant.Name,
			string(permission.Key),
			string(permission.RangeEnd),
		); err != nil {
			return fmt.Errorf("revoking etcd role %q permission: %w", grant.Name, err)
		}
	}
	if bound {
		return nil
	}
	return ensureEtcdUserRole(ctx, c, grant.Name, grant.Name, true)
}

// grantEtcdPermissions gives role grant.Name every permission in grant that it
// lacks, given the permissions it holds now, and returns those it should not
// hold.
func grantEtcdPermissions(
	ctx context.Context,
	c etcdAuthClient,
	grant etcdIdentityGrant,
	existing []*authpb.Permission,
) (obsolete []*authpb.Permission, err error) {
	wanted := make(map[etcdRange]bool, len(grant.Permissions))
	for _, p := range grant.Permissions {
		wanted[etcdRange{p.Key, p.RangeEnd}] = true
	}
	held := make(map[etcdRange]authpb.Permission_Type, len(existing))
	for _, p := range existing {
		r := etcdRange{string(p.Key), string(p.RangeEnd)}
		held[r] = p.PermType
		if !wanted[r] {
			obsolete = append(obsolete, p)
		}
	}
	for _, permission := range grant.Permissions {
		heldType, found := held[etcdRange{permission.Key, permission.RangeEnd}]
		if !found || heldType != permission.Type {
			if _, err := c.RoleGrantPermission(
				ctx,
				grant.Name,
				permission.Key,
				permission.RangeEnd,
				clientv3.PermissionType(permission.Type),
			); err != nil {
				return nil, fmt.Errorf("granting etcd role %q permission: %w", grant.Name, err)
			}
		}
	}
	return obsolete, nil
}
