package request

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
	"github.com/crossplane/crossplane-runtime/v2/pkg/test"
	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
	"github.com/google/go-cmp/cmp"
	"github.com/pkg/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Antrakos/provider-http-async/apis/cluster/request/v1alpha2"
	"github.com/Antrakos/provider-http-async/apis/common"
	httpClient "github.com/Antrakos/provider-http-async/internal/clients/http"
	"github.com/Antrakos/provider-http-async/internal/service"
	"github.com/Antrakos/provider-http-async/internal/service/request/observe"
	"github.com/Antrakos/provider-http-async/internal/service/request/requestgen"
	"github.com/Antrakos/provider-http-async/internal/service/request/requestmapping"
)

const (
	providerName    = "http-test"
	testRequestName = "test-request"
	testNamespace   = "testns"
)

var (
	errNotFound = errors.New(observe.ErrObjectNotFound)
)

var (
	testForProvider = v1alpha2.AsyncRequestParameters{
		Payload: v1alpha2.Payload{
			Body:    "{\"username\": \"john_doe\", \"email\": \"john.doe@example.com\"}",
			BaseUrl: "https://api.example.com/users",
		},
		Mappings: []v1alpha2.Mapping{
			testPostMapping,
			testGetMapping,
			testPutMapping,
			testDeleteMapping,
		},
	}
)

var (
	testPostMapping = v1alpha2.Mapping{
		Method: "POST",
		Body:   "{ username: .payload.body.username, email: .payload.body.email }",
		URL:    ".payload.baseUrl",
	}

	testPutMapping = v1alpha2.Mapping{
		Method: "PUT",
		Body:   "{ username: \"john_doe_new_username\" }",
		URL:    "(.payload.baseUrl + \"/\" + .response.body.id)",
	}

	testGetMapping = v1alpha2.Mapping{
		Method: "GET",
		URL:    "(.payload.baseUrl + \"/\" + .response.body.id)",
	}

	testDeleteMapping = v1alpha2.Mapping{
		Method: "DELETE",
		URL:    "(.payload.baseUrl + \"/\" + .response.body.id)",
	}
)

type httpRequestModifier func(request *v1alpha2.AsyncRequest)

func httpRequest(rm ...httpRequestModifier) *v1alpha2.AsyncRequest {
	r := &v1alpha2.AsyncRequest{
		ObjectMeta: v1.ObjectMeta{
			Name:      testRequestName,
			Namespace: testNamespace,
		},
		Spec: v1alpha2.AsyncRequestSpec{
			ClusterManagedResourceSpec: xpv2.ClusterManagedResourceSpec{
				ProviderConfigReference: &xpv2.Reference{
					Name: providerName,
				},
			},
			ForProvider: testForProvider,
		},
		Status: v1alpha2.AsyncRequestStatus{},
	}

	for _, m := range rm {
		m(r)
	}

	return r
}

type MockSendRequestFn func(ctx context.Context, method string, url httpClient.Data, body httpClient.Data, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error)

type MockHttpClient struct {
	MockSendRequest MockSendRequestFn
}

func (c *MockHttpClient) SendRequest(ctx context.Context, method string, url httpClient.Data, body httpClient.Data, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
	return c.MockSendRequest(ctx, method, url, body, headers, tlsConfigData)
}

func Test_isUpToDate(t *testing.T) {
	type args struct {
		http      httpClient.Client
		localKube client.Client
		mg        *v1alpha2.AsyncRequest
	}
	type want struct {
		result ObserveRequestDetails
		err    error
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"ObjectIdKnownBeforeCreate": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body:       `{"username":"john_doe_new_username"}`,
								StatusCode: 200,
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{
							Method: "GET",
							URL:    "(\"http://some.org/\" + \"1423\")",
						},
					}
				}),
			},
			want: want{
				err: nil,
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username":"john_doe_new_username"}`,
							StatusCode: 200,
						},
					},
					Synced: true,
				},
			},
		},
		"ObjectNotFoundEmptyStatus": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = ""
					r.Status.Response.StatusCode = 0
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		"ObjectNotFoundPostFailed": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.RequestDetails.Method = http.MethodPost
					r.Status.Response.StatusCode = 400
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		"ObjectNotFound404StatusCode": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body:       "",
								StatusCode: http.StatusNotFound,
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.StatusCode = http.StatusNotFound
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		"FailBodyNotJSON": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body: "not a JSON",
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = `{"username":"john_doe_new_username"}`
					r.Status.Response.StatusCode = http.StatusOK
				}),
			},
			want: want{
				err: errors.Errorf(errNotValidJSON, "response body", "not a JSON"),
			},
		},
		"SuccessNotSynced": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body:       `{"username":"old_name"}`,
								StatusCode: 200,
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = `{"username":"john_doe_new_username"}`
					r.Status.Response.StatusCode = http.StatusOK
				}),
			},
			want: want{
				err: nil,
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username":"old_name"}`,
							Headers:    nil,
							StatusCode: 200,
						},
					},
					ResponseError: nil,
					Synced:        false,
				},
			},
		},
		"SuccessNoPUTMapping": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body:       `{"username":"old_name"}`,
								StatusCode: 200,
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = `{"username":"john_doe_new_username"}`
					r.Status.Response.StatusCode = 200
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						testPostMapping,
						testGetMapping,
						testDeleteMapping,
					}
				}),
			},
			want: want{
				err: nil,
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username":"old_name"}`,
							Headers:    nil,
							StatusCode: 200,
						},
					},
					ResponseError: nil,
					Synced:        true,
				},
			},
		},
		"SuccessJSONBody": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{
							HttpResponse: httpClient.HttpResponse{
								Body:       `{"username":"john_doe_new_username"}`,
								StatusCode: 200,
							},
						}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = `{"username":"john_doe_new_username"}`
					r.Status.Response.StatusCode = 200
				}),
			},
			want: want{
				err: nil,
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username":"john_doe_new_username"}`,
							Headers:    nil,
							StatusCode: 200,
						},
					},
					ResponseError: nil,
					Synced:        true,
				},
			},
		},
		"MissingMappingObjectNotCreated": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = ""
					r.Status.Response.StatusCode = 0
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						testPostMapping,
						testPutMapping,
						testDeleteMapping,
						// No GET or OBSERVE mapping
					}
				}),
			},
			want: want{
				err: errors.Errorf(requestmapping.ErrMappingNotFound, "OBSERVE", http.MethodGet),
			},
		},
		"MissingMappingObjectCreated": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (resp httpClient.HttpDetails, err error) {
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response.Body = `{"id": "123"}`
					r.Status.Response.StatusCode = 201
					r.Status.RequestDetails.Method = http.MethodPost
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						testPostMapping,
						testPutMapping,
						testDeleteMapping,
						// No GET or OBSERVE mapping
					}
				}),
			},
			want: want{
				err: errors.Errorf(requestmapping.ErrMappingNotFound, "OBSERVE", http.MethodGet),
			},
		},
		// Empty externalRef + OBSERVE URL referencing .status.externalRef + no prior identity:
		// the URL collapses onto the collection endpoint (.../models/), which returns 200 with a
		// list body. The identity gate routes to ErrObjectNotFound (Create) BEFORE firing the
		// OBSERVE HTTP call — no malformed request is made. This is the vertex-exp-model regression
		// (bug-empty-externalref-observe-hits-list-endpoint-skips-create.md): without the gate the
		// 200 is read as "exists but drifted", UPDATE is fired to the same broken URL, PATCH 404 is
		// swallowed, and CREATE is never called.
		"EmptyExternalRef_ObserveURLReferencesIt_RoutesToCreate_NoHTTPCall": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						t.Errorf("OBSERVE must not fire when externalRef is empty and the URL references it; got %s %s", method, url.Decrypted)
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					// Fresh resource: no prior response, no externalRef, no anchor.
					r.Status.Response = v1alpha2.Response{}
					r.Status.ExternalRef = ""
					r.Spec.ForProvider.Payload.BaseUrl = "https://aiplatform.googleapis.com/v1beta1/projects/p/locations/us-central1"
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body"},
						{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
						{Method: "PATCH", Action: "UPDATE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
					}
					// CUSTOM expectedResponseCheck that would report drift against a list body —
					// proving the gate fires before drift detection, not via the missing-mapping terminal.
					r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `.response.body.displayName == .payload.body.model.displayName`,
					}
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		// Explicit identity model: after a poll failure, persistPollFailureResponse writes the REAL
		// poll response to status.response (statusCode=200, method=POST for inspection) — no faked
		// 5xx. Because the OBSERVE URL references .status.externalRef, routing is on the externalRef
		// path, which consults .status.externalRef (empty here) and NEVER .status.response. So a
		// populated 200 response does NOT route the resource to OBSERVE/Update — the identity gate
		// still routes an empty-externalRef, externalRef-keyed resource to Create() regardless of the
		// stored response. No OBSERVE HTTP call is made. (Previously this needed the 500 lie to make
		// base's !(POST && IsHTTPError) guard fire; the path split makes the write routing-inert.)
		"PollFailureRealResponse_EmptyExternalRef_RoutesToCreate_NoHTTPCall": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						t.Errorf("OBSERVE must not fire after a poll-failure write with empty externalRef; got %s %s", method, url.Decrypted)
						return httpClient.HttpDetails{}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					// The poll-failure write: the real poll response persisted as-is (wire-200 with an
					// error body). Routing must ignore this and key off the empty externalRef.
					r.Status.Response = v1alpha2.Response{
						Body:       `{"done": true, "error": {"message": "quota exceeded"}}`,
						StatusCode: http.StatusOK,
					}
					r.Status.RequestDetails = v1alpha2.Mapping{Method: http.MethodPost}
					r.Status.ExternalRef = ""
					r.Spec.ForProvider.Payload.BaseUrl = "https://aiplatform.googleapis.com/v1beta1/projects/p/locations/us-central1"
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body"},
						{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
					}
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		// The gate is URL-specific: a constant OBSERVE URL (or one not keyed on .status.externalRef)
		// does not collapse when externalRef is empty, so OBSERVE must run and answer on its own
		// merits. Here OBSERVE returns 200 (the imported resource exists at a fixed URL) and the
		// CUSTOM check reports up-to-date — the resource is NOT routed to Create().
		"EmptyExternalRef_ConstantObserveURL_ObserveRunsNormally": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						if !strings.HasPrefix(url.Decrypted.(string), "http://some.org/") {
							t.Errorf("expected OBSERVE against the constant URL, got %s", url.Decrypted)
						}
						return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{
							StatusCode: 200,
							Body:       `{"username":"john_doe"}`,
						}}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response = v1alpha2.Response{}
					r.Status.ExternalRef = ""
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "GET", Action: "OBSERVE", URL: `("http://some.org/" + "1423")`},
					}
				}),
			},
			want: want{
				err: nil,
				result: ObserveRequestDetails{
					Synced: true,
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							StatusCode: 200,
							Body:       `{"username":"john_doe"}`,
						},
					},
				},
			},
		},
		// The gate is identity-specific: once externalRef is set (an established identity, e.g.
		// after CREATE+poll completed, or an import), OBSERVE runs against the real resource URL
		// even though the template references externalRef. A 404 here still routes to Create() —
		// via the existing HTTP-non-2xx gate, not the identity gate — proving the two coexist.
		"ExternalRefSet_ObserveURLReferencesIt_ObserveRuns_404RoutesToCreate": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: http.StatusNotFound}}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.Response = v1alpha2.Response{}
					r.Status.ExternalRef = "models/imported-789"
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
					}
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		// resourceExistsCheck=false on a parent that always returns 200: the owned sub-resource is
		// absent, so IsUpToDate reports ErrObjectNotFound -> the controller calls Create(). This is
		// the Vertex deployedModel fix (bug-observe-always-fires-blocks-create-for-subresources.md).
		// The OBSERVE URL references .status.externalRef, so this exercises resourceExistsCheck on
		// the externalRef path (the path the PRD assigns the gate to).
		"ResourceExistsCheckFalse_RoutesToCreate": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						// Parent endpoint always returns 200; no deployedModel with our externalRef.
						return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{
							StatusCode: 200,
							Body:       `{"deployedModels": []}`,
						}}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.ExternalRef = "model-789"
					r.Status.Response.StatusCode = 200 // object already observed before
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Body: ".payload.body"},
						{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/endpoints/" + .status.externalRef`},
					}
					r.Spec.ForProvider.ResourceExistsCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `(.response.body.deployedModels // []) as $m | .status.externalRef as $ref | ($m | map(select(.id == $ref)) | length > 0)`,
					}
					r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `.response.body.deployedModels != null`,
					}
				}),
			},
			want: want{
				err: errNotFound,
			},
		},
		// resourceExistsCheck=true (sub-resource present) then expectedResponseCheck=false (drift),
		// with an UPDATE mapping present: normal drift -> Synced=false (NOT a terminal error).
		// The OBSERVE URL references .status.externalRef, so this exercises the externalRef path's
		// drift detection after the exists gate (the PRD's "drift -> Update" case on that path).
		"ResourceExistsCheckTrue_ThenDrift_WithUpdateMapping": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{
							StatusCode: 200,
							Body:       `{"deployedModels": [{"id": "model-789"}]}`,
						}}, nil
					},
				},
				localKube: &test.MockClient{
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					r.Status.ExternalRef = "model-789"
					r.Status.Response.StatusCode = 200
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Body: ".payload.body"},
						{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/endpoints/" + .status.externalRef`},
						{Method: "PUT", Action: "UPDATE", URL: `.payload.baseUrl + "/endpoints/" + .status.externalRef`, Body: ".payload.body"},
					}
					r.Spec.ForProvider.ResourceExistsCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `(.response.body.deployedModels // []) as $m | .status.externalRef as $ref | ($m | map(select(.id == $ref)) | length > 0)`,
					}
					r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
						Type: v1alpha2.ExpectedResponseCheckTypeCustom,
						// Drift: claim the resource is NOT up to date.
						Logic: `false`,
					}
				}),
			},
			want: want{
				result: ObserveRequestDetails{
					Synced: false,
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							StatusCode: 200,
							Body:       `{"deployedModels": [{"id": "model-789"}]}`,
						},
					},
				},
				err: nil,
			},
		},
	}
	for name, tc := range cases {
		tc := tc // Create local copies of loop variables

		t.Run(name, func(t *testing.T) {
			svcCtx := service.NewServiceContext(context.Background(), tc.args.localKube, logging.NewNopLogger(), tc.args.http, nil)
			crCtx := service.NewRequestCRContext(tc.args.mg)
			got, gotErr := IsUpToDate(svcCtx, crCtx)
			if diff := cmp.Diff(tc.want.err, gotErr, test.EquateErrors()); diff != "" {
				t.Fatalf("isUpToDate(...): -want error, +got error: %s", diff)
			}
			if diff := cmp.Diff(tc.want.result, got); diff != "" {
				t.Errorf("isUpToDate(...): -want result, +got result: %s", diff)
			}
		})
	}
}

func Test_determineResponseCheck(t *testing.T) {
	type args struct {
		ctx         context.Context
		cr          *v1alpha2.AsyncRequest
		details     httpClient.HttpDetails
		responseErr error
		localKube   client.Client
	}

	type want struct {
		result ObserveRequestDetails
		err    error
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"DefaultResponseCheckSynced": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							Payload: v1alpha2.Payload{
								Body:    "{\"username\": \"john_doe\", \"email\": \"john.doe@example.com\"}",
								BaseUrl: "https://api.example.com/users",
							},
							Mappings: []v1alpha2.Mapping{
								testPostMapping,
								testGetMapping,
								testDeleteMapping,
								testPutMapping,
							},
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type: v1alpha2.ExpectedResponseCheckTypeDefault,
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe_new_username"}`,
						Headers:    nil,
						StatusCode: 200,
					},
				},
				responseErr: nil,
			},
			want: want{
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username": "john_doe_new_username"}`,
							StatusCode: 200,
						},
					},
					Synced: true,
				},
				err: nil,
			},
		},
		"DefaultResponseCheckUnsynced": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							Payload: v1alpha2.Payload{
								Body:    "{\"username\": \"john_doe\", \"email\": \"john.doe@example.com\"}",
								BaseUrl: "https://api.example.com/users",
							},
							Mappings: []v1alpha2.Mapping{
								testPostMapping,
								testGetMapping,
								testDeleteMapping,
								testPutMapping,
							},
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type: v1alpha2.ExpectedResponseCheckTypeDefault,
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe"}`,
						Headers:    nil,
						StatusCode: 0,
					},
				},
				responseErr: nil,
			},
			want: want{
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body: `{"username": "john_doe"}`,
						},
					},
					Synced: false,
				},
				err: nil,
			},
		},
		"CustomResponseCheckFails": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
								Logic: `.foo == "baz"`,
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe"}`,
						Headers:    nil,
						StatusCode: 0,
					},
				},
				responseErr: nil,
			},
			// Drift detected (CUSTOM check false) with no UPDATE mapping -> terminal error
			// rather than a silent Synced:false that the reconciler would report as
			// ReconcileSuccess. See bug-errors-not-propagated-to-status-conditions.md (B).
			want: want{
				result: ObserveRequestDetails{
					TerminalError: errUpdateMappingNotFound,
				},
				err: nil,
			},
		},
		"UnknownResponseCheckType": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type: "UnknownType",
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe"}`,
						Headers:    nil,
						StatusCode: 0,
					},
				},
				responseErr: nil,
			},
			want: want{
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body: `{"username": "john_doe"}`,
						},
					},
					Synced: true,
				},
				err: nil,
			},
		},
		// DEFAULT check with NO UPDATE mapping: the DEFAULT check compares the response to the
		// UPDATE body, so with no UPDATE mapping it cannot detect drift and reports up-to-date.
		// This is the intended behavior for create-only resources (CREATE/OBSERVE only) that are
		// in sync — they are NOT a stuck state and stay Ready=True. The missing-mapping terminal
		// applies only to the CUSTOM check, which reports drift explicitly.
		"DefaultCheckNoUpdateMapping_StaysUpToDate": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							Payload: v1alpha2.Payload{
								Body:    `{"username": "john_doe"}`,
								BaseUrl: "https://api.example.com/users",
							},
							Mappings: []v1alpha2.Mapping{
								testPostMapping,
								testGetMapping,
								testDeleteMapping, // no PUT/UPDATE
							},
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type: v1alpha2.ExpectedResponseCheckTypeDefault,
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe"}`,
						Headers:    nil,
						StatusCode: 200,
					},
				},
				responseErr: nil,
			},
			want: want{
				result: ObserveRequestDetails{
					Details: httpClient.HttpDetails{
						HttpResponse: httpClient.HttpResponse{
							Body:       `{"username": "john_doe"}`,
							StatusCode: 200,
						},
					},
					Synced: true,
				},
				err: nil,
			},
		},
		// CUSTOM check reports drift (false) with NO UPDATE mapping -> terminal error, and it
		// persists status.polling.terminalError so IsUpToDate short-circuits on the next
		// reconcile (Gap 3). Asserts the returned terminal (the persisted side-effect is
		// exercised by the controller test across reconciles).
		"CustomCheckDriftNoUpdateMapping_PersistsTerminal": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							ExpectedResponseCheck: v1alpha2.ExpectedResponseCheck{
								Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
								Logic: `false`,
							},
						},
					},
				},
				details: httpClient.HttpDetails{
					HttpResponse: httpClient.HttpResponse{
						Body:       `{"username": "john_doe"}`,
						StatusCode: 200,
					},
				},
				responseErr: nil,
				localKube: &test.MockClient{
					MockGet:          test.NewMockGetFn(nil),
					MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
				},
			},
			want: want{
				result: ObserveRequestDetails{
					TerminalError: errUpdateMappingNotFound,
				},
				err: nil,
			},
		},
	}

	for name, tc := range cases {
		tc := tc // Create local copies of loop variables

		t.Run(name, func(t *testing.T) {
			localKube := tc.args.localKube
			if localKube == nil {
				localKube = &test.MockClient{MockGet: test.NewMockGetFn(nil), MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil)}
			}
			svcCtx := service.NewServiceContext(tc.args.ctx, localKube, logging.NewNopLogger(), nil, nil)
			crCtx := service.NewRequestCRContext(tc.args.cr)
			got, gotErr := determineIfUpToDate(svcCtx, crCtx, tc.args.details, tc.args.responseErr)
			if diff := cmp.Diff(tc.want.err, gotErr, test.EquateErrors()); diff != "" {
				t.Fatalf("determineResponseCheck(...): -want error, +got error: %s", diff)
			}

			if diff := cmp.Diff(tc.want.result, got); diff != "" {
				t.Fatalf("determineResponseCheck(...): -want result, +got result: %s", diff)
			}
		})
	}
}

func Test_isObjectValidForObservation(t *testing.T) {
	type args struct {
		cr *v1alpha2.AsyncRequest
	}

	type want struct {
		valid bool
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"ValidStatusCode": {
			args: args{
				cr: &v1alpha2.AsyncRequest{
					Status: v1alpha2.AsyncRequestStatus{
						Response: v1alpha2.Response{
							Body:       "",
							StatusCode: http.StatusOK,
						},
						RequestDetails: v1alpha2.Mapping{
							Method: http.MethodGet,
						},
					},
				},
			},
			want: want{
				valid: true,
			},
		},
		"EmptyStatusCode": {
			args: args{
				cr: &v1alpha2.AsyncRequest{
					Status: v1alpha2.AsyncRequestStatus{
						Response: v1alpha2.Response{
							Body:       "",
							StatusCode: 0,
						},
					},
				},
			},
			want: want{
				valid: false,
			},
		},
		"POSTMethodWithErrorResponse": {
			args: args{
				cr: &v1alpha2.AsyncRequest{
					Status: v1alpha2.AsyncRequestStatus{
						Response: v1alpha2.Response{
							Body:       "some response",
							StatusCode: http.StatusInternalServerError,
						},
						RequestDetails: v1alpha2.Mapping{
							Method: http.MethodPost,
						},
					},
				},
			},
			want: want{
				valid: false,
			},
		},
		"POSTMethodWithoutErrorResponse": {
			args: args{
				cr: &v1alpha2.AsyncRequest{
					Status: v1alpha2.AsyncRequestStatus{
						Response: v1alpha2.Response{
							Body:       "some response",
							StatusCode: http.StatusOK,
						},
						RequestDetails: v1alpha2.Mapping{
							Method: http.MethodPost,
						},
					},
				},
			},
			want: want{
				valid: true,
			},
		},
	}

	for name, tc := range cases {
		tc := tc // Create local copies of loop variables

		t.Run(name, func(t *testing.T) {
			crCtx := service.NewRequestCRContext(tc.args.cr)
			got := isObjectValidForObservation(crCtx)

			if diff := cmp.Diff(tc.want.valid, got); diff != "" {
				t.Errorf("isObjectValidForObservation(...): -want valid, +got valid: %s", diff)
			}
		})
	}
}

func Test_urlReferencesExternalRef(t *testing.T) {
	cases := map[string]struct {
		url  string
		want bool
	}{
		"ReferencesExternalRef":             {`.payload.baseUrl + "/models/" + .status.externalRef`, true},
		"ReferencesExternalRefOnly":         {`.status.externalRef`, true},
		"ConstantURL":                       {`("http://some.org/" + "1423")`, false},
		"KeyedOnResponseBodyId":             {`(.payload.baseUrl + "/" + .response.body.id)`, false},
		"Empty":                             {"", false},
		"ReferencesPollResponseNotExternal": {`"https://host/" + .poll.response.body.name`, false},
	}
	for name, tc := range cases {
		tc := tc
		t.Run(name, func(t *testing.T) {
			if got := urlReferencesExternalRef(tc.url); got != tc.want {
				t.Errorf("urlReferencesExternalRef(%q) = %v, want %v", tc.url, got, tc.want)
			}
		})
	}
}

func Test_urlReferencesResponse(t *testing.T) {
	cases := map[string]struct {
		url  string
		want bool
	}{
		"KeyedOnResponseBodyId":  {`(.payload.baseUrl + "/" + .response.body.id)`, true},
		"ReferencesResponseOnly": {`.response.body.name`, true},
		"ConstantURL":            {`("http://some.org/" + "1423")`, false},
		"ExternalRefOnly":        {`.status.externalRef`, false},
		"Empty":                  {"", false},
		// .status.response is the stored status field, not the live mutate-response root —
		// it must NOT count as a response-keyed identity (else it would falsely trip the guard).
		"StatusResponseNotCounted": {`.payload.baseUrl + "/" + .status.response.body.id`, false},
	}
	for name, tc := range cases {
		tc := tc
		t.Run(name, func(t *testing.T) {
			if got := urlReferencesResponse(tc.url); got != tc.want {
				t.Errorf("urlReferencesResponse(%q) = %v, want %v", tc.url, got, tc.want)
			}
		})
	}
}

func Test_requestDetails(t *testing.T) {
	type args struct {
		ctx    context.Context
		cr     *v1alpha2.AsyncRequest
		action string
	}

	type want struct {
		result requestgen.RequestDetails
		err    error
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"ValidMappingForGET": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							Payload: v1alpha2.Payload{
								Body:    "{\"username\": \"john_doe\", \"email\": \"john.doe@example.com\"}",
								BaseUrl: "https://api.example.com/users",
							},
							Mappings: []v1alpha2.Mapping{
								testGetMapping,
							},
						},
					},
				},
				action: v1alpha2.ActionObserve,
			},
			want: want{
				result: requestgen.RequestDetails{
					Url: httpClient.Data{Encrypted: "https://api.example.com/users/", Decrypted: "https://api.example.com/users/"},
					Body: httpClient.Data{
						Encrypted: "",
						Decrypted: "",
					},
					Headers: httpClient.Data{
						Encrypted: map[string][]string{},
						Decrypted: map[string][]string{},
					},
				},
				err: nil,
			},
		},
		"ValidMappingForPOST": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{
							Payload: v1alpha2.Payload{
								Body:    "{\"username\": \"john_doe\", \"email\": \"john.doe@example.com\"}",
								BaseUrl: "https://api.example.com/users",
							}, Mappings: []v1alpha2.Mapping{
								testPostMapping,
							},
						},
					},
				},
				action: v1alpha2.ActionCreate,
			},
			want: want{
				result: requestgen.RequestDetails{
					Url: httpClient.Data{Encrypted: "https://api.example.com/users", Decrypted: "https://api.example.com/users"},
					Body: httpClient.Data{
						Encrypted: `{"email":"john.doe@example.com","username":"john_doe"}`,
						Decrypted: `{"email":"john.doe@example.com","username":"john_doe"}`,
					},
					Headers: httpClient.Data{
						Encrypted: map[string][]string{},
						Decrypted: map[string][]string{},
					},
				},
				err: nil,
			},
		},
		"MappingNotFound": {
			args: args{
				ctx: context.Background(),
				cr: &v1alpha2.AsyncRequest{
					Spec: v1alpha2.AsyncRequestSpec{
						ForProvider: v1alpha2.AsyncRequestParameters{},
					},
				},
				action: "UNKNOWN_METHOD",
			},
			want: want{
				result: requestgen.RequestDetails{},
				err:    errors.Errorf(requestmapping.ErrMappingNotFound, "UNKNOWN_METHOD", http.MethodGet),
			},
		},
	}

	for name, tc := range cases {
		tc := tc

		t.Run(name, func(t *testing.T) {
			mapping, err := requestmapping.GetMapping(&tc.args.cr.Spec.ForProvider, tc.args.action, logging.NewNopLogger())
			if err != nil {
				if diff := cmp.Diff(tc.want.err, err, test.EquateErrors()); diff != "" {
					t.Fatalf("requestDetails(...): -want error, +got error: %s", diff)
				}
				return
			}
			svcCtx := service.NewServiceContext(tc.args.ctx, nil, logging.NewNopLogger(), nil, nil)
			crCtx := service.NewRequestCRContext(tc.args.cr)
			got, gotErr := requestgen.GenerateValidRequestDetails(svcCtx, crCtx, mapping)
			if diff := cmp.Diff(tc.want.err, gotErr, test.EquateErrors()); diff != "" {
				t.Fatalf("requestDetails(...): -want error, +got error: %s", diff)
			}

			if diff := cmp.Diff(tc.want.result, got); diff != "" {
				t.Fatalf("requestDetails(...): -want result, +got result: %s", diff)
			}
		})
	}
}

// TestIsUpToDate_InFlightAnchor_Routing covers the Gap-1 resume-routing fix: when a
// polling.response anchor is in flight, IsUpToDate must not fire OBSERVE and must route
// the resume back to DeployAction via the right controller action.
func TestIsUpToDate_InFlightAnchor_Routing(t *testing.T) {
	// A resource whose CREATE mapping polls and whose OBSERVE/UPDATE URLs depend on
	// .status.externalRef — the Vertex deployedModel shape (no UPDATE mapping would also
	// exercise this, but here we keep UPDATE to prove the externalRef gate, not the
	// mapping lookup, drives routing).
	buildCR := func(setExternalRef bool) *v1alpha2.AsyncRequest {
		cr := httpRequest()
		cr.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
			{Method: "GET", Action: "OBSERVE", URL: ".payload.baseUrl + \"/\" + .status.externalRef"},
		}
		cr.SetPollingResponse(map[string]interface{}{"body": map[string]interface{}{"name": "op-1"}})
		if setExternalRef {
			cr.Status.ExternalRef = "model-789"
		}
		return cr
	}

	t.Run("NoExternalRef_ReturnsObjectNotFound_RoutesToCreate", func(t *testing.T) {
		// CREATE+poll still running: externalRef unset → ErrObjectNotFound so the controller
		// calls Create() and resumes the poll via the CREATE mapping. This is the case that
		// breaks for no-UPDATE-mapping resources if routed through Update().
		cr := buildCR(false)
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire while the anchor is in flight; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		_, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err == nil || err.Error() != observe.ErrObjectNotFound {
			t.Fatalf("expected ErrObjectNotFound to route resume through Create(), got %v", err)
		}
	})

	t.Run("ExternalRefSet_ReturnsNotUpToDate_RoutesToUpdateOrDelete", func(t *testing.T) {
		// An UPDATE/REMOVE LRO is in flight with externalRef already resolved: report
		// not-up-to-date so the controller calls Update() / holds the finalizer for Delete(),
		// whose URLs resolve via .status.externalRef.
		cr := buildCR(true)
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire while the anchor is in flight; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Synced {
			t.Error("expected Synced=false (not up to date) so the controller re-enters DeployAction")
		}
	})

	// Delete-during-create-poll: deletion requested while a CREATE+poll LRO is still in flight
	// (anchor set, externalRef not yet written). The non-deleted path returns ErrObjectNotFound to
	// route through Create(); on a deletion reconcile that would make the managed reconciler drop
	// the finalizer immediately and orphan the in-flight cloud operation. Instead IsUpToDate must
	// report the resource as existing (InFlight, no error) so the reconciler enters its delete
	// branch and calls Delete(), which detects this shape and resumes the CREATE poll.
	t.Run("NoExternalRef_Deleted_ReturnsInFlight_RoutesToDelete", func(t *testing.T) {
		cr := buildCR(false)
		now := v1.Now()
		cr.DeletionTimestamp = &now
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire while the anchor is in flight; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err != nil {
			t.Fatalf("expected no error (routes to Delete, not orphan-on-ErrObjectNotFound), got %v", err)
		}
		if !got.InFlight {
			t.Error("expected InFlight=true so the controller reports ResourceExists:true and calls Delete() to resume the CREATE poll")
		}
		if got.Synced {
			t.Error("expected Synced=false (not up to date)")
		}
	})

	// Delete-during-terminal: a CREATE+poll resumed during deletion failed terminally. The terminal
	// short-circuit runs before the in-flight branch, so without a WasDeleted guard the terminal
	// observation would be returned as a Go error and the managed reconciler would bail before its
	// delete branch — stalling Terminating forever. The guard discriminates by anchor + externalRef:
	//
	//   - anchor nil + externalRef empty: the terminal confirmed nothing was created (operation-failure
	//     terminal cleared the anchor) → abandon (ErrObjectNotFound) so the finalizer is dropped.
	//   - anchor retained: server-side LRO state is UNKNOWN (timeout / bad polling.url) → stall visibly
	//     (terminal observation, finalizer held) for operator intervention.
	//   - anchor nil + externalRef set: the terminal occurred on an EXISTING resource (UPDATE/REMOVE LRO,
	//     non-polling mutate, missing-UPDATE-mapping) → must NOT abandon (would orphan) → stall.
	deletedTerminalCR := func(setExternalRef, retainAnchor bool) *v1alpha2.AsyncRequest {
		cr := httpRequest()
		cr.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
			{Method: "GET", Action: "OBSERVE", URL: ".payload.baseUrl + \"/\" + .status.externalRef"},
		}
		now := v1.Now()
		cr.DeletionTimestamp = &now
		cr.Status.TerminalError = "terminal: operation failed"
		cr.SetObservedGeneration(0) // generation(0) == observedGeneration(0) → terminal short-circuit active
		if retainAnchor {
			cr.SetPollingResponse(map[string]interface{}{"body": map[string]interface{}{"name": "op-1"}})
		}
		if setExternalRef {
			cr.Status.ExternalRef = "model-789"
		}
		return cr
	}

	t.Run("DeletedTerminal_AnchorNil_ExternalRefEmpty_Abandons", func(t *testing.T) {
		cr := deletedTerminalCR(false, false)
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		_, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err == nil || err.Error() != observe.ErrObjectNotFound {
			t.Fatalf("expected ErrObjectNotFound (abandon nothing-created terminal during deletion), got %v", err)
		}
	})

	t.Run("DeletedTerminal_AnchorRetained_Stalls", func(t *testing.T) {
		cr := deletedTerminalCR(false, true)
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err != nil {
			t.Fatalf("expected no error (stall visibly, not abandon), got %v", err)
		}
		if got.TerminalError == "" {
			t.Error("expected TerminalError set (visible stall) for unknown-state terminal with anchor retained during deletion")
		}
	})

	t.Run("DeletedTerminal_AnchorNil_ExternalRefSet_DoesNotAbandon", func(t *testing.T) {
		// A terminal on an EXISTING resource (externalRef set) must NOT be abandoned — that would
		// orphan the real cloud resource. It must stall so the operator can intervene or the spec
		// can be fixed. This guards the externalRef=="" condition on the abandon branch.
		cr := deletedTerminalCR(true, false)
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				t.Errorf("OBSERVE must not fire; got %s %s", method, url.Decrypted)
				return httpClient.HttpDetails{}, nil
			},
		}, nil)
		got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
		if got.TerminalError == "" {
			t.Error("expected TerminalError set (stall) for a terminal on an existing resource during deletion — must NOT abandon and orphan")
		}
	})
}

// TestIsUpToDate_TerminalClear_ResetsStartedAt covers Gap 2 and Gap 5: a spec change
// (generation drift past a terminal failure) clears TerminalError and resets StartedAt so
// the resumed operation gets a fresh polling.timeout budget, then falls through to resume.
func TestIsUpToDate_TerminalClear_ResetsStartedAt(t *testing.T) {
	startedAt := v1.Now()
	cr := httpRequest()
	cr.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
		{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
		{Method: "GET", Action: "OBSERVE", URL: ".payload.baseUrl + \"/\" + .status.externalRef"},
	}
	// Terminal failure recorded at generation 1 with a stale StartedAt.
	cr.Status.TerminalError = "polling timeout after 30s for operation op-1"
	cr.Status.Polling.StartedAt = &startedAt
	cr.Status.SetObservedGeneration(1)
	cr.Generation = 2 // spec changed since the terminal failure → generation drift
	// No anchor set here so IsUpToDate falls through to a normal observe after the clear;
	// the assertion is solely about the clear side-effects.
	cr.Status.Response = v1alpha2.Response{StatusCode: 0, Body: ""}

	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			// OBSERVE GET for an uncreated resource: returns 404 → ErrObjectNotFound.
			return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: http.StatusNotFound}}, nil
		},
	}, nil)

	_, _ = IsUpToDate(svcCtx, service.NewRequestCRContext(cr))

	if cr.Status.TerminalError != "" {
		t.Errorf("expected TerminalError cleared on generation drift, got %q", cr.Status.TerminalError)
	}
	if cr.Status.Polling.StartedAt != nil {
		t.Errorf("expected StartedAt reset to nil for a fresh timeout budget, got %v", cr.Status.Polling.StartedAt)
	}
}

// TestIsUpToDate_Import_SeededExternalRef_ObserveRuns_NoCreate verifies the PRD's import case
// (Gap 1): a resource imported via crossplane.io/external-name has status.externalRef seeded by
// the controller with NO spec.externalRef expression. Because the OBSERVE URL references
// .status.externalRef, routing is on the externalRef path; the identity gate keys off the VALUE
// (seeded), not the expression, so OBSERVE runs against the real URL and Create is never called.
func TestIsUpToDate_Import_SeededExternalRef_ObserveRuns_NoCreate(t *testing.T) {
	observeCalled := false
	httpMock := &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			observeCalled = true
			// The imported resource exists at its real URL: baseUrl + "/models/" + externalRef.
			if !strings.HasSuffix(url.Decrypted.(string), "/models/789") {
				t.Errorf("expected OBSERVE against the imported resource URL .../models/789, got %s", url.Decrypted)
			}
			return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{
				StatusCode: 200,
				Body:       `{"name":"models/789","displayName":"imported-model"}`,
			}}, nil
		},
	}
	// Import shape: status.externalRef seeded from external-name; NO spec.externalRef expression.
	// The OBSERVE URL references .status.externalRef → externalRef-driven path.
	cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
		r.Status.ExternalRef = "789"
		r.Spec.ForProvider.Payload.BaseUrl = "https://aiplatform.googleapis.com/v1beta1/projects/p/locations/us-central1"
		// Deliberately no ExternalRef expression — this is the import.
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body"},
			{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
		}
		r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
			Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
			Logic: `.response.body.displayName == "imported-model"`,
		}
	})
	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), httpMock, nil)
	got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
	if err != nil {
		t.Fatalf("expected no error (imported resource observes, not Create): %v", err)
	}
	if !observeCalled {
		t.Error("expected OBSERVE to fire against the imported resource's real URL")
	}
	if !got.Synced {
		t.Error("expected Synced=true for an imported resource that matches its spec")
	}
}

// TestIsUpToDate_ResponseDriven_BaseParity verifies the response-driven path: an OBSERVE URL that
// does NOT reference .status.externalRef routes exactly like base provider-http. status.response is
// the identity signal; there is no identity gate, no anchor. A failed CREATE (POST 500 stored) reads
// as not-created → ErrObjectNotFound (Create); a successful CREATE (stored response) → Observe runs.
func TestIsUpToDate_ResponseDriven_BaseParity(t *testing.T) {
	// Mappings keyed on .response.body.id, NOT .status.externalRef → response-driven path.
	mappings := []v1alpha2.Mapping{
		{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Body: ".payload.body"},
		{Method: "GET", Action: "OBSERVE", URL: `(.payload.baseUrl + "/" + .response.body.id)`},
		{Method: "PUT", Action: "UPDATE", URL: `(.payload.baseUrl + "/" + .response.body.id)`},
	}
	base := func(mod func(*v1alpha2.AsyncRequest)) *v1alpha2.AsyncRequest {
		return httpRequest(func(r *v1alpha2.AsyncRequest) {
			r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com/users"
			r.Spec.ForProvider.Mappings = mappings
			r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
				Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
				Logic: `.response.body.username == "john_doe"`,
			}
			mod(r)
		})
	}

	t.Run("FailedCreate_StoredPost500_Non2xxObserve_RoutesToCreate", func(t *testing.T) {
		// A prior failed CREATE (POST 500) stored: isObjectValidForObservation reads
		// !(POST && IsHTTPError(500)) == false → objectNotCreated is true. On the response-driven
		// path OBSERVE still fires (base behavior — the gate is on the response, not the pre-flight),
		// and a non-2xx OBSERVE result with objectNotCreated routes to ErrObjectNotFound (Create).
		// No identity gate is reachable on this path; status.response is the sole created-signal.
		cr := base(func(r *v1alpha2.AsyncRequest) {
			r.Status.RequestDetails.Method = http.MethodPost
			r.Status.Response.StatusCode = 500
		})
		observeCalled := false
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				observeCalled = true
				return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: http.StatusNotFound}}, nil
			},
		}, nil)
		_, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if !observeCalled {
			t.Error("expected OBSERVE to fire on the response-driven path (base behavior)")
		}
		if err == nil || err.Error() != observe.ErrObjectNotFound {
			t.Fatalf("expected ErrObjectNotFound (Create) for a non-2xx OBSERVE with objectNotCreated, got %v", err)
		}
	})

	t.Run("SuccessfulCreate_StoredResponse_ObserveRuns", func(t *testing.T) {
		// A prior successful CREATE (201) stored → isObjectValidForObservation is true → OBSERVE
		// fires and reports up-to-date against the real URL.
		cr := base(func(r *v1alpha2.AsyncRequest) {
			r.Status.RequestDetails.Method = http.MethodPost
			r.Status.Response.StatusCode = 201
			r.Status.Response.Body = `{"id": "123", "username": "john_doe"}`
		})
		observeCalled := false
		svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				observeCalled = true
				if !strings.HasSuffix(url.Decrypted.(string), "/users/123") {
					t.Errorf("expected OBSERVE against .../users/123, got %s", url.Decrypted)
				}
				return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{
					StatusCode: 200, Body: `{"id":"123","username":"john_doe"}`,
				}}, nil
			},
		}, nil)
		got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
		if err != nil {
			t.Fatalf("expected no error (established resource observes), got %v", err)
		}
		if !observeCalled {
			t.Error("expected OBSERVE to fire for a stored successful CREATE")
		}
		if !got.Synced {
			t.Error("expected Synced=true when the observed resource matches")
		}
	})
}

// TestIsUpToDate_ExternalRef_AllowedStatusCode_DoesNotRouteToCreate verifies Gap 3: on the
// externalRef path, a non-2xx OBSERVE status listed in spec.allowedStatusCodes is NOT an error, so
// the resource is treated as existing (falls through to drift) rather than routed to Create.
func TestIsUpToDate_ExternalRef_AllowedStatusCode_DoesNotRouteToCreate(t *testing.T) {
	observeCalled := false
	cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
		r.Status.ExternalRef = "789"
		r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com"
		r.Spec.ForProvider.AllowedStatusCodes = []int{418}
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body"},
			{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
		}
		r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
			Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
			Logic: `.response.body.ok == true`,
		}
	})
	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			observeCalled = true
			return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: 418, Body: `{"ok": true}`}}, nil
		},
	}, nil)
	got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
	if err != nil {
		t.Fatalf("an allow-listed non-2xx must NOT route to Create on the externalRef path, got err: %v", err)
	}
	if !observeCalled {
		t.Error("expected OBSERVE to fire on the externalRef path")
	}
	if !got.Synced {
		t.Error("expected Synced=true: the allow-listed 418 response matches expectedResponseCheck")
	}
}

// TestIsUpToDate_PolledResponseIdentity_Rejected verifies the guard that closes the one shape the
// two-model identity split cannot support: polling configured + an OBSERVE URL keyed on the mutate
// .response body (not .status.externalRef). A polled resource has no stable .response identity
// across the poll, so the URL cannot resolve — it must be rejected as a terminal config error
// rather than stall silently. CEL rejects this at admission; this covers the runtime guard.
func TestIsUpToDate_PolledResponseIdentity_Rejected(t *testing.T) {
	httpMock := &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			t.Errorf("no HTTP call must be made for a rejected polled-response-identity spec; got %s %s", method, url.Decrypted)
			return httpClient.HttpDetails{}, nil
		},
	}
	// CREATE declares polling; OBSERVE keys identity on .response.body.id — the rejected shape.
	cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
		r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com/models"
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body",
				Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
			{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/" + .response.body.id`},
		}
	})
	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), httpMock, nil)
	got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
	if err != nil {
		t.Fatalf("expected the guard to surface a terminal observation (not a Go error), got err: %v", err)
	}
	if got.TerminalError != errPolledResponseIdentity {
		t.Errorf("expected terminal error %q, got %q", errPolledResponseIdentity, got.TerminalError)
	}
	if cr.Status.TerminalError != errPolledResponseIdentity {
		t.Errorf("expected the terminal to be persisted to status.terminalError, got %q", cr.Status.TerminalError)
	}
}

// TestIsUpToDate_PolledExternalRefIdentity_NotRejected is the negative control: polling + an
// OBSERVE URL keyed on .status.externalRef is the blessed identity path and must NOT be rejected.
func TestIsUpToDate_PolledExternalRefIdentity_NotRejected(t *testing.T) {
	cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
		r.Status.ExternalRef = "" // fresh: identity gate routes to Create, but NOT via the guard
		r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com/models"
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body",
				Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
			{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
		}
	})
	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			t.Errorf("empty externalRef must route to Create via the identity gate, not fire OBSERVE; got %s %s", method, url.Decrypted)
			return httpClient.HttpDetails{}, nil
		},
	}, nil)
	got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
	// The identity gate (not the guard) routes an empty externalRef to Create.
	if err == nil || err.Error() != observe.ErrObjectNotFound {
		t.Fatalf("expected ErrObjectNotFound from the identity gate, got %v", err)
	}
	if got.TerminalError != "" {
		t.Errorf("polled + externalRef-keyed OBSERVE must NOT be rejected as terminal, got %q", got.TerminalError)
	}
}

// TestIsUpToDate_PolledConstantURL_NotRejected is a negative control: polling + a constant OBSERVE
// URL (no .response, no .status.externalRef) is legal — it self-corrects via a 404 → Create.
func TestIsUpToDate_PolledConstantURL_NotRejected(t *testing.T) {
	observeCalled := false
	cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
		r.Status.Response.StatusCode = 200 // established via a prior response (response-driven path)
		r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com/singleton"
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
			{Method: "POST", Action: "CREATE", URL: ".payload.baseUrl", Body: ".payload.body",
				Polling: &common.Polling{URL: ".response.body.name", Done: ".poll.response.body.done == true"}},
			{Method: "GET", Action: "OBSERVE", URL: ".payload.baseUrl"},
		}
		r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
			Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
			Logic: `.response.body.ready == true`,
		}
	})
	svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
		MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
			observeCalled = true
			return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: 200, Body: `{"ready": true}`}}, nil
		},
	}, nil)
	got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
	if err != nil {
		t.Fatalf("polled + constant OBSERVE URL must be legal, got err: %v", err)
	}
	if got.TerminalError != "" {
		t.Errorf("polled + constant OBSERVE URL must NOT be rejected, got %q", got.TerminalError)
	}
	if !observeCalled {
		t.Error("expected OBSERVE to fire for a polled constant-URL resource")
	}
}

func TestIsUpToDate_ExternalRef_NonSuccessStatusClassification(t *testing.T) {
	const observeErrStatusUnknown = "OBSERVE returned status code %d; the resource state is unknown and the resource is not treated as removed"

	type args struct {
		statusCode   int
		allowed      []int
		isRemoved    *v1alpha2.ExpectedResponseCheck
		beingDeleted bool
	}
	type want struct {
		err      error
		observed bool
		synced   bool
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"NotFoundRoutesToCreate": {
			args: args{statusCode: http.StatusNotFound},
			want: want{err: errNotFound, observed: true},
		},
		"ServiceUnavailableIsUnknownNotGone": {
			args: args{statusCode: http.StatusServiceUnavailable},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusServiceUnavailable), observed: true},
		},
		"ServiceUnavailableDuringDeletionIsUnknownNotGone": {
			args: args{statusCode: http.StatusServiceUnavailable, beingDeleted: true},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusServiceUnavailable), observed: true},
		},
		"TooManyRequestsIsUnknownNotGone": {
			args: args{statusCode: http.StatusTooManyRequests},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusTooManyRequests), observed: true},
		},
		"UnauthorizedIsUnknownNotGone": {
			args: args{statusCode: http.StatusUnauthorized},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusUnauthorized), observed: true},
		},
		"ForbiddenDuringDeletionIsUnknownNotGone": {
			args: args{statusCode: http.StatusForbidden, beingDeleted: true},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusForbidden), observed: true},
		},
		"AllowedStatusCodeFallsThroughToDrift": {
			args: args{statusCode: http.StatusTeapot, allowed: []int{http.StatusTeapot}},
			want: want{observed: true, synced: true},
		},
		"CustomIsRemovedCheckDecidesGone": {
			args: args{
				statusCode: http.StatusServiceUnavailable,
				isRemoved: &v1alpha2.ExpectedResponseCheck{
					Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
					Logic: `.response.statusCode == 503`,
				},
			},
			want: want{err: errNotFound, observed: true},
		},
		"CustomIsRemovedCheckNotMatchedKeepsUnknownState": {
			args: args{
				statusCode: http.StatusServiceUnavailable,
				isRemoved: &v1alpha2.ExpectedResponseCheck{
					Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
					Logic: `.response.statusCode == 410`,
				},
			},
			want: want{err: errors.Errorf(observeErrStatusUnknown, http.StatusServiceUnavailable), observed: true},
		},
	}

	for name, tc := range cases {
		tc := tc

		t.Run(name, func(t *testing.T) {
			observed := false
			cr := httpRequest(func(r *v1alpha2.AsyncRequest) {
				r.Status.ExternalRef = "789"
				r.Spec.ForProvider.Payload.BaseUrl = "https://api.example.com"
				r.Spec.ForProvider.AllowedStatusCodes = tc.args.allowed
				r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
					{Method: "POST", Action: "CREATE", URL: `.payload.baseUrl + "/models:upload"`, Body: ".payload.body"},
					{Method: "GET", Action: "OBSERVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
					{Method: "DELETE", Action: "REMOVE", URL: `.payload.baseUrl + "/models/" + .status.externalRef`},
				}
				r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
					Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
					Logic: `.response.body.ok == true`,
				}
				if tc.args.isRemoved != nil {
					r.Spec.ForProvider.IsRemovedCheck = *tc.args.isRemoved
				}
				if tc.args.beingDeleted {
					now := v1.Now()
					r.SetDeletionTimestamp(&now)
				}
			})
			svcCtx := service.NewServiceContext(context.Background(), mockKube(), logging.NewNopLogger(), &MockHttpClient{
				MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body, headers httpClient.Data, tlsConfig *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
					observed = true
					return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: tc.args.statusCode, Body: `{"ok": true}`}}, nil
				},
			}, nil)

			got, err := IsUpToDate(svcCtx, service.NewRequestCRContext(cr))
			if diff := cmp.Diff(tc.want.err, err, test.EquateErrors()); diff != "" {
				t.Fatalf("IsUpToDate(...): -want error, +got error: %s", diff)
			}
			if observed != tc.want.observed {
				t.Errorf("OBSERVE fired = %v, want %v", observed, tc.want.observed)
			}
			if got.Synced != tc.want.synced {
				t.Errorf("Synced = %v, want %v", got.Synced, tc.want.synced)
			}
		})
	}
}

// Test_isUpToDate_ExternalRefFromObserveResponse covers identity adoption on the
// response-driven OBSERVE path: the remote object already exists, so CREATE never fires and
// the mutate response that normally carries the id never arrives. spec.externalRef is then
// evaluated against the OBSERVE response — once, and only while status.externalRef is empty.
func Test_isUpToDate_ExternalRefFromObserveResponse(t *testing.T) {
	const observeURL = `.payload.baseUrl + "/users?username=bot"`

	type args struct {
		http      httpClient.Client
		localKube client.Client
		mg        *v1alpha2.AsyncRequest
	}
	type want struct {
		err         error
		externalRef string
		// gets counts LocalKube.Get calls: the extraction fetches the CR only when it has a
		// value to persist, so a non-zero count proves a status write was prepared.
		gets int
	}

	okObserve := func(respBody string) httpClient.Client {
		return &MockHttpClient{
			MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body httpClient.Data, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
				return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: http.StatusOK, Body: respBody}}, nil
			},
		}
	}
	var gets int // Get calls made during the subtest, reset per case
	countingKube := func() client.Client {
		return &test.MockClient{
			MockGet: func(_ context.Context, _ client.ObjectKey, _ client.Object) error {
				gets++
				return nil
			},
			MockStatusUpdate: test.NewMockSubResourceUpdateFn(nil),
		}
	}
	observeOnly := func(r *v1alpha2.AsyncRequest) {
		r.Status.Response = v1alpha2.Response{}
		r.Status.ExternalRef = ""
		r.Spec.ForProvider.ExternalRef = `.response.body | (if type == "string" then fromjson else . end) | (if type == "array" then .[0].id else .id end) | tostring`
		r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{{Method: http.MethodGet, Action: "OBSERVE", URL: observeURL}}
	}

	cases := map[string]struct {
		args args
		want want
	}{
		"Adopted_IdentityExtractedFromObserveResponse": {
			args: args{
				http:      okObserve(`[{"id":45850452,"username":"bot"}]`),
				localKube: countingKube(),
				mg:        httpRequest(observeOnly),
			},
			want: want{externalRef: "45850452", gets: 1},
		},
		"ExistingIdentityNotOverwritten": {
			args: args{
				http:      okObserve(`[{"id":45850452,"username":"bot"}]`),
				localKube: countingKube(),
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					observeOnly(r)
					r.Status.ExternalRef = "existing-1"
				}),
			},
			want: want{externalRef: "existing-1"},
		},
		// The documented dual-shape expression also handles an API that answers the lookup with a
		// single object rather than a list.
		"ObjectShapedObserveResponse": {
			args: args{
				http:      okObserve(`{"id":777,"username":"bot"}`),
				localKube: countingKube(),
				mg:        httpRequest(observeOnly),
			},
			want: want{externalRef: "777", gets: 1},
		},
		// An error response on an already-created resource is not mined either: the body of a 500
		// is not the resource, whatever ids it happens to carry.
		"Non2xxOnAlreadyCreated_NoExtraction": {
			args: args{
				http: &MockHttpClient{
					MockSendRequest: func(ctx context.Context, method string, url httpClient.Data, body httpClient.Data, headers httpClient.Data, tlsConfigData *httpClient.TLSConfigData) (httpClient.HttpDetails, error) {
						return httpClient.HttpDetails{HttpResponse: httpClient.HttpResponse{StatusCode: http.StatusInternalServerError, Body: `{"id":999}`}}, nil
					},
				},
				localKube: countingKube(),
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					observeOnly(r)
					r.Status.Response = v1alpha2.Response{Body: `[{"id":45850452}]`, StatusCode: http.StatusOK}
					r.Spec.ForProvider.Mappings = []v1alpha2.Mapping{
						testPostMapping,
						{Method: http.MethodGet, Action: "OBSERVE", URL: observeURL},
						testPutMapping,
					}
				}),
			},
		},
		// The sub-resource is absent (resourceExistsCheck false) even though the parent returned
		// 200 with an id in its body: routing goes to CREATE and no identity may be mined from it.
		"SubResourceAbsent_NoExtraction": {
			args: args{
				http:      okObserve(`{"id":999}`),
				localKube: countingKube(),
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					observeOnly(r)
					r.Spec.ForProvider.ExternalRef = `.response.body.id | tostring`
					r.Spec.ForProvider.ResourceExistsCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `.response.body.present == true`,
					}
				}),
			},
			want: want{err: errNotFound},
		},
		// An expression written for the mutate response shape (an object, here an array) yields
		// nothing against the OBSERVE body: logged, left empty, and no status write is issued.
		"ExpressionYieldsNothing_NoWrite": {
			args: args{
				http:      okObserve(`[{"id":45850452,"username":"bot"}]`),
				localKube: countingKube(),
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					observeOnly(r)
					r.Spec.ForProvider.ExternalRef = `.response.body.id`
				}),
			},
		},
		// A missing-UPDATE-mapping terminal must not gain an identity: the empty externalRef is
		// what lets a deleted copy of that stalled shape be abandoned instead of held Terminating.
		"TerminalObservation_NoExtraction": {
			args: args{
				http:      okObserve(`[{"id":45850452,"username":"bot"}]`),
				localKube: countingKube(),
				mg: httpRequest(func(r *v1alpha2.AsyncRequest) {
					observeOnly(r)
					r.Spec.ForProvider.ExpectedResponseCheck = v1alpha2.ExpectedResponseCheck{
						Type:  v1alpha2.ExpectedResponseCheckTypeCustom,
						Logic: `false`,
					}
				}),
			},
			// One Get, from SetTerminalFailure persisting the terminal — not from extraction.
			want: want{gets: 1},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			gets = 0
			svcCtx := service.NewServiceContext(context.Background(), tc.args.localKube, logging.NewNopLogger(), tc.args.http, nil)
			_, gotErr := IsUpToDate(svcCtx, service.NewRequestCRContext(tc.args.mg))
			if diff := cmp.Diff(tc.want.err, gotErr, test.EquateErrors()); diff != "" {
				t.Fatalf("IsUpToDate(...): -want error, +got error: %s", diff)
			}
			if tc.args.mg.Status.ExternalRef != tc.want.externalRef {
				t.Errorf("status.externalRef = %q, want %q", tc.args.mg.Status.ExternalRef, tc.want.externalRef)
			}
			if gets != tc.want.gets {
				t.Errorf("LocalKube.Get calls = %d, want %d", gets, tc.want.gets)
			}
		})
	}
}
