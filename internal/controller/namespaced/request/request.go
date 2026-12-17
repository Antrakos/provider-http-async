/*
Copyright 2024 The Crossplane Authors.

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

package request

import (
	"context"
	"time"

	"github.com/crossplane/crossplane-runtime/v2/pkg/feature"
	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
	"github.com/pkg/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/crossplane/crossplane-runtime/v2/pkg/controller"
	"github.com/crossplane/crossplane-runtime/v2/pkg/event"
	"github.com/crossplane/crossplane-runtime/v2/pkg/meta"
	"github.com/crossplane/crossplane-runtime/v2/pkg/ratelimiter"
	"github.com/crossplane/crossplane-runtime/v2/pkg/reconciler/managed"
	"github.com/crossplane/crossplane-runtime/v2/pkg/resource"
	"github.com/crossplane/crossplane-runtime/v2/pkg/statemetrics"
	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"

	"github.com/Antrakos/provider-http-async/apis/common"
	"github.com/Antrakos/provider-http-async/apis/namespaced/request/v1alpha2"
	apisv1alpha2 "github.com/Antrakos/provider-http-async/apis/namespaced/v1alpha2"
	httpClient "github.com/Antrakos/provider-http-async/internal/clients/http"
	"github.com/Antrakos/provider-http-async/internal/service"
	"github.com/Antrakos/provider-http-async/internal/service/request"
	"github.com/Antrakos/provider-http-async/internal/service/request/observe"
	"github.com/Antrakos/provider-http-async/internal/service/request/statushandler"
	"github.com/Antrakos/provider-http-async/internal/utils"
)

const (
	errNotRequest              = "managed resource is not a namespaced AsyncRequest custom resource"
	errTrackPCUsage            = "cannot track ProviderConfig usage"
	errNewHttpClient           = "cannot create new HTTP client"
	errFailedToSendHttpRequest = "failed to execute HTTP action"
	errFailedToCheckIfUpToDate = "failed to check if request is up to date"
	errGetLatestVersion        = "failed to get the latest version of the resource"
	errExtractCredentials      = "cannot extract credentials"
	errBuildTLSConfig          = "failed to build TLS configuration"

	errGetPC  = "cannot get ProviderConfig"
	errGetCPC = "cannot get ClusterProviderConfig"

	errInvalidAuthSelection = "invalid auth configuration"

	// terminalErrorPrefix is the stable prefix on the Ready condition message for any
	// terminal/stuck state (terminal poll failure or a missing UPDATE mapping). It lets a
	// consumer/grep distinguish a stuck state from a transient reconcile error.
	terminalErrorPrefix = "Terminal error: "

	defaultProviderConfig = "default"
)

// Setup adds a controller that reconciles namespaced AsyncRequest managed resources.
func Setup(mgr ctrl.Manager, o controller.Options, timeout, pollJitter time.Duration) error {
	name := managed.ControllerName(v1alpha2.RequestGroupKind)

	reconcilerOptions := []managed.ReconcilerOption{
		managed.WithExternalConnecter(&connector{
			logger:          o.Logger,
			kube:            mgr.GetClient(),
			usage:           resource.NewProviderConfigUsageTracker(mgr.GetClient(), &apisv1alpha2.ProviderConfigUsage{}),
			newHttpClientFn: httpClient.NewClient,
		}),
		managed.WithLogger(o.Logger.WithValues("controller", name)),
		managed.WithPollInterval(o.PollInterval),
		managed.WithTimeout(timeout),
		managed.WithRecorder(event.NewAPIRecorder(mgr.GetEventRecorderFor(name))),
		managed.WithDeterministicExternalName(true),
	}

	if pollJitter > 0 {
		// A poll-interval annotation at or below the jitter could make the jittered interval
		// zero or negative, and controller-runtime does not requeue when RequeueAfter <= 0.
		// A floor of twice the jitter keeps the jittered interval at least as long as the jitter.
		reconcilerOptions = append(reconcilerOptions,
			managed.WithPollJitterHook(pollJitter),
			managed.WithMinPollInterval(2*pollJitter),
		)
	}

	if o.Features.Enabled(feature.EnableBetaManagementPolicies) {
		reconcilerOptions = append(reconcilerOptions, managed.WithManagementPolicies())
	}

	if o.MetricOptions != nil {
		reconcilerOptions = append(reconcilerOptions, managed.WithMetricRecorder(o.MetricOptions.MRMetrics))

		if err := mgr.Add(statemetrics.NewMRStateRecorder(
			mgr.GetClient(), o.Logger, o.MetricOptions.MRStateMetrics, &v1alpha2.AsyncRequestList{}, o.MetricOptions.PollStateMetricInterval)); err != nil {
			return err
		}
	}

	r := managed.NewReconciler(mgr,
		resource.ManagedKind(v1alpha2.RequestGroupVersionKind),
		reconcilerOptions...,
	)

	return ctrl.NewControllerManagedBy(mgr).
		Named(name).
		WithOptions(o.ForControllerRuntime()).
		WithEventFilter(resource.DesiredStateChanged()).
		For(&v1alpha2.AsyncRequest{}).
		Complete(ratelimiter.NewReconciler(name, r, o.GlobalRateLimiter))
}

// A connector is expected to produce an ExternalClient when its Connect method
// is called.
type connector struct {
	logger          logging.Logger
	kube            client.Client
	usage           *resource.ProviderConfigUsageTracker
	newHttpClientFn func(log logging.Logger, timeout time.Duration, creds string) (httpClient.Client, error)
}

// Connect creates a new external client using the provider config.
func (c *connector) Connect(ctx context.Context, mg resource.Managed) (managed.ExternalClient, error) {
	cr, ok := mg.(*v1alpha2.AsyncRequest)
	if !ok {
		return nil, errors.New(errNotRequest)
	}

	l := c.logger.WithValues("namespacedRequest", cr.Name)

	if err := c.usage.Track(ctx, cr); err != nil {
		return nil, errors.Wrap(err, errTrackPCUsage)
	}

	if cr.GetProviderConfigReference() == nil {
		cr.SetProviderConfigReference(&xpv2.ProviderConfigReference{
			Name: defaultProviderConfig,
			Kind: "ClusterProviderConfig",
		})
		l.Debug("No providerConfigRef specified, defaulting to 'default'")
	}

	cd, providerTLS, providerOIDC, providerGCP, err := c.resolveProviderConfig(ctx, mg)
	if err != nil {
		return nil, err
	}

	h, err := c.buildHTTPClient(ctx, l, cr, cd, providerOIDC, providerGCP)
	if err != nil {
		// Auth-selection violations are configuration errors, not transient
		// failures: report the resource Synced=False so the reconciler stops
		// re-firing until the spec is fixed. Any other error (credential
		// extraction, client construction) is a normal reconcile error.
		var authErr *httpClient.AuthSelectionError
		if errors.As(err, &authErr) {
			cr.Status.SetConditions(
				xpv2.Unavailable().WithMessage(authErr.Error()),
				xpv2.ReconcileError(errors.Wrap(err, errInvalidAuthSelection)),
			)
			_ = c.kube.Status().Update(ctx, cr)
			return nil, errors.Wrap(err, errInvalidAuthSelection)
		}
		return nil, err
	}

	tlsConfigData, err := c.buildTLSConfigData(ctx, cr, providerTLS)
	if err != nil {
		return nil, errors.Wrap(err, errBuildTLSConfig)
	}

	return &external{
		localKube:     c.kube,
		logger:        l,
		http:          h,
		tlsConfigData: tlsConfigData,
	}, nil
}

// resolveProviderConfig fetches credentials, TLS, OIDC, and GCP from the referenced
// ProviderConfig or ClusterProviderConfig. credentials is returned as a pointer
// (nil when the config omits it, which is now valid since the credential-free
// identity paths — gcp/oidc — are themselves authentication mechanisms).
func (c *connector) resolveProviderConfig(ctx context.Context, mg resource.Managed) (*apisv1alpha2.ProviderCredentials, *common.TLSConfig, *common.OIDCConfig, *common.GCPAuth, error) {
	m := mg.(resource.ModernManaged)
	ref := m.GetProviderConfigReference()
	switch ref.Kind {
	case "ProviderConfig":
		pc := &apisv1alpha2.ProviderConfig{}
		if err := c.kube.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: m.GetNamespace()}, pc); err != nil {
			return nil, nil, nil, nil, errors.Wrap(err, errGetPC)
		}
		return pc.Spec.Credentials, pc.Spec.TLS, pc.Spec.OIDC, pc.Spec.GCP, nil
	case "ClusterProviderConfig":
		cpc := &apisv1alpha2.ClusterProviderConfig{}
		if err := c.kube.Get(ctx, types.NamespacedName{Name: ref.Name}, cpc); err != nil {
			return nil, nil, nil, nil, errors.Wrap(err, errGetCPC)
		}
		return cpc.Spec.Credentials, cpc.Spec.TLS, cpc.Spec.OIDC, cpc.Spec.GCP, nil
	default:
		return nil, nil, nil, nil, errors.Errorf("unsupported provider config kind: %s", ref.Kind)
	}
}

// buildHTTPClient constructs the HTTP client, resolving credentials and wrapping
// it with an identity block (OIDC or GCP) when set. It enforces the auth-selection
// rules (≥1 of credentials/gcp/oidc; gcp xor oidc; reject credentials+identity) by
// returning an httpClient.AuthSelectionError, which the caller surfaces as a
// Synced=False condition.
func (c *connector) buildHTTPClient(ctx context.Context, l logging.Logger, cr *v1alpha2.AsyncRequest, cd *apisv1alpha2.ProviderCredentials, providerOIDC *common.OIDCConfig, providerGCP *common.GCPAuth) (httpClient.Client, error) {
	effectiveGCP := common.MergeGCPConfigs(cr.Spec.ForProvider.GCP, providerGCP)
	effectiveOIDC := common.MergeOIDCConfigs(cr.Spec.ForProvider.OIDC, providerOIDC)

	if err := httpClient.ValidateAuthSelection(httpClient.AuthSelection{
		CredentialsSet: cd != nil,
		GCP:            effectiveGCP,
		OIDC:           effectiveOIDC,
	}); err != nil {
		return nil, err
	}

	creds := ""
	if cd != nil {
		data, err := resource.CommonCredentialExtractor(ctx, cd.Source, c.kube, cd.CommonCredentialSelectors)
		if err != nil {
			return nil, errors.Wrap(err, errExtractCredentials)
		}
		creds = string(data)
	}

	h, err := c.newHttpClientFn(l, utils.WaitTimeout(cr.Spec.ForProvider.WaitTimeout), creds)
	if err != nil {
		return nil, errors.Wrap(err, errNewHttpClient)
	}

	// gcp and oidc are validated as mutually exclusive above; at most one is set.
	if effectiveGCP != nil {
		h, err = httpClient.NewGCPClient(ctx, h, effectiveGCP)
		if err != nil {
			return nil, errors.Wrap(err, errNewHttpClient)
		}
	} else if effectiveOIDC != nil {
		h = httpClient.NewOIDCClient(h, effectiveOIDC)
	}
	return h, nil
}

// buildTLSConfigData merges TLS configuration from the resource and provider, then loads cert data.
func (c *connector) buildTLSConfigData(ctx context.Context, cr *v1alpha2.AsyncRequest, providerTLS *common.TLSConfig) (*httpClient.TLSConfigData, error) {
	merged := httpClient.MergeTLSConfigs(cr.Spec.ForProvider.TLSConfig, providerTLS)
	if cr.Spec.ForProvider.InsecureSkipTLSVerify {
		if merged == nil {
			merged = &common.TLSConfig{}
		}
		merged.InsecureSkipVerify = true
	}
	return httpClient.LoadTLSConfig(ctx, c.kube, merged)
}

// An ExternalClient observes, then either creates, updates, or deletes an
// external resource to ensure it reflects the managed resource's desired state.
type external struct {
	localKube     client.Client
	logger        logging.Logger
	http          httpClient.Client
	tlsConfigData *httpClient.TLSConfigData
}

func (c *external) Observe(ctx context.Context, mg resource.Managed) (managed.ExternalObservation, error) {
	cr, ok := mg.(*v1alpha2.AsyncRequest)
	if !ok {
		return managed.ExternalObservation{}, errors.New(errNotRequest)
	}

	svcCtx := service.NewServiceContext(ctx, c.localKube, c.logger, c.http, c.tlsConfigData)
	crCtx := service.NewRequestCRContext(cr)

	// Import / orphan-recovery: seed status.externalRef from crossplane.io/external-name
	// if it is not yet populated.
	//
	// Crossplane's default NameAsExternalName initializer auto-populates the
	// external-name annotation with metadata.name for every resource, so its mere
	// presence does not signal an import. Only seed when the user explicitly set it
	// to something *other* than the object name — otherwise externalRef would be
	// polluted with the meaningless k8s name and leak into OBSERVE/UPDATE/DELETE URLs.
	if crCtx.Status().GetExternalRefValue() == "" {
		if extName := meta.GetExternalName(cr); extName != "" && extName != cr.GetName() {
			crCtx.StatusWriter().SetExternalRef(extName)
			if err := c.localKube.Status().Update(ctx, cr); err != nil {
				return managed.ExternalObservation{}, errors.Wrap(err, "failed to seed externalRef from external-name annotation")
			}
		}
	}

	observeRequestDetails, err := request.IsUpToDate(svcCtx, crCtx)
	if err != nil && err.Error() == observe.ErrObjectNotFound {
		return managed.ExternalObservation{
			ResourceExists: false,
		}, nil
	}

	if err != nil {
		return managed.ExternalObservation{}, errors.Wrap(err, errFailedToCheckIfUpToDate)
	}

	// Terminal failure: a prior poll failed terminally (polling.error non-null, bad/empty
	// polling.url, or timeout) OR OBSERVE detected a stuck state (resource out of sync with
	// no UPDATE mapping). Both are persisted to status.polling.terminalError + observedGeneration
	// (poll terminals in DeployAction, the missing-mapping terminal in determineIfUpToDate), so
	// IsUpToDate short-circuits on GetTerminalError() and stops re-firing OBSERVE/CREATE/UPDATE
	// until a spec change (generation drift) clears the terminal via clearTerminalError. Surface
	// Ready=False with a "Terminal error: " message and return an error so the managed reconciler
	// reports Synced=False (ReconcileError) and persists. Returning up-to-date would let the
	// reconciler overwrite Synced with ReconcileSuccess, hiding the failure; returning an error
	// guarantees both conditions stay honest. For a poll terminal the anchor is retained, so a
	// corrected spec resumes the operation rather than re-creating.
	if observeRequestDetails.TerminalError != "" {
		msg := terminalErrorPrefix + observeRequestDetails.TerminalError
		cr.Status.SetConditions(xpv2.Unavailable().WithMessage(msg))
		return managed.ExternalObservation{}, errors.New(msg)
	}

	statusHandler, err := statushandler.NewStatusHandler(svcCtx, crCtx, observeRequestDetails.Details, observeRequestDetails.ResponseError)
	if err != nil {
		return managed.ExternalObservation{}, err
	}

	synced := observeRequestDetails.Synced
	if synced {
		statusHandler.ResetFailures()
	}

	// An in-flight UPDATE/REMOVE long-running operation is still settling: report Ready=False
	// (Creating) so a consumer does not mistake a polling resource for ready. This branch is
	// reached only when status.polling.response is set AND externalRef is set (the UPDATE/REMOVE
	// resume); the CREATE+poll resume (externalRef unset) returns ErrObjectNotFound and routes to
	// Create(), whose success the reconciler reports as Creating() itself. Synced reflects the
	// returned ResourceUpToDate (false here): the reconciler calls Update(), which resumes the
	// poll — if the poll is still running it returns nil → ReconcileSuccess, and if it completes
	// or fails the next reconcile reports accordingly.
	if observeRequestDetails.InFlight {
		cr.Status.SetConditions(xpv2.Creating())
	} else {
		cr.Status.SetConditions(xpv2.Available())
	}
	err = statusHandler.SetRequestStatus()
	if err != nil {
		return managed.ExternalObservation{}, errors.Wrap(err, " failed updating status")
	}

	return managed.ExternalObservation{
		ResourceExists:    true,
		ResourceUpToDate:  synced,
		ConnectionDetails: nil,
	}, nil
}

func (c *external) Create(ctx context.Context, mg resource.Managed) (managed.ExternalCreation, error) {
	cr, ok := mg.(*v1alpha2.AsyncRequest)
	if !ok {
		return managed.ExternalCreation{}, errors.New(errNotRequest)
	}

	// Get the latest version of the resource before deploying
	if err := c.localKube.Get(ctx, types.NamespacedName{Name: cr.Name, Namespace: cr.Namespace}, cr); err != nil {
		return managed.ExternalCreation{}, errors.Wrap(err, errGetLatestVersion)
	}

	svcCtx := service.NewServiceContext(ctx, c.localKube, c.logger, c.http, c.tlsConfigData)
	crCtx := service.NewRequestCRContext(cr)
	return managed.ExternalCreation{}, errors.Wrap(request.DeployAction(svcCtx, crCtx, v1alpha2.ActionCreate), errFailedToSendHttpRequest)
}

func (c *external) Update(ctx context.Context, mg resource.Managed) (managed.ExternalUpdate, error) {
	cr, ok := mg.(*v1alpha2.AsyncRequest)
	if !ok {
		return managed.ExternalUpdate{}, errors.New(errNotRequest)
	}

	// Get the latest version of the resource before deploying
	if err := c.localKube.Get(ctx, types.NamespacedName{Name: cr.Name, Namespace: cr.Namespace}, cr); err != nil {
		return managed.ExternalUpdate{}, errors.Wrap(err, errGetLatestVersion)
	}

	svcCtx := service.NewServiceContext(ctx, c.localKube, c.logger, c.http, c.tlsConfigData)
	crCtx := service.NewRequestCRContext(cr)
	return managed.ExternalUpdate{}, errors.Wrap(request.DeployAction(svcCtx, crCtx, v1alpha2.ActionUpdate), errFailedToSendHttpRequest)
}

func (c *external) Delete(ctx context.Context, mg resource.Managed) (managed.ExternalDelete, error) {
	cr, ok := mg.(*v1alpha2.AsyncRequest)
	if !ok {
		return managed.ExternalDelete{}, errors.New(errNotRequest)
	}

	// Get the latest version of the resource before deploying
	if err := c.localKube.Get(ctx, types.NamespacedName{Name: cr.Name, Namespace: cr.Namespace}, cr); err != nil {
		return managed.ExternalDelete{}, errors.Wrap(err, errGetLatestVersion)
	}

	svcCtx := service.NewServiceContext(ctx, c.localKube, c.logger, c.http, c.tlsConfigData)
	crCtx := service.NewRequestCRContext(cr)

	// A CREATE long-running operation may still be in flight when deletion is requested: the
	// poll anchor (status.polling.response) is set but externalRef is not yet populated (it is
	// written only on poll completion). The REMOVE mapping's URL resolves via .status.externalRef,
	// so firing it now would target an empty/invalid URL. Resume the CREATE poll first — using
	// the CREATE mapping's polling block, not REMOVE — until the LRO completes. On completion
	// externalRef is populated and the anchor is cleared; the reconciler requeues with the
	// finalizer retained, and the next reconcile's Observe routes back here to fire REMOVE against
	// the now-resolvable URL. Awaiting is bounded by polling.timeout. If the resumed poll fails
	// terminally, IsUpToDate's terminal short-circuit decides abandon-vs-stall: a nothing-created
	// terminal (operation failure, anchor cleared, externalRef empty) drops the finalizer; an
	// unknown-state terminal (timeout / bad polling.url, anchor retained) stalls visibly with the
	// finalizer held so an operator can investigate. Returning nil here (budget-expiry mid-poll)
	// requeues with the finalizer retained.
	if crCtx.Status().GetPollingResponse() != nil && crCtx.Status().GetExternalRefValue() == "" {
		return managed.ExternalDelete{}, errors.Wrap(request.DeployAction(svcCtx, crCtx, v1alpha2.ActionCreate), errFailedToSendHttpRequest)
	}

	return managed.ExternalDelete{}, errors.Wrap(request.DeployAction(svcCtx, crCtx, v1alpha2.ActionRemove), errFailedToSendHttpRequest)
}

// Disconnect does nothing. It never returns an error.
func (c *external) Disconnect(_ context.Context) error {
	return nil
}
