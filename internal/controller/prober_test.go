// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
	apisv1alpha2 "github.com/kcp-dev/sdk/apis/apis/v1alpha2"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

var probeTarget = ProbeTarget{
	Export:     "kubernetesclusters.krop.opendefense.cloud",
	Cluster:    "c1",
	APIVersion: "krop.opendefense.cloud/v1alpha1",
	Namespace:  "default",
	Name:       "demo",
	UID:        "uid-1",
}

const (
	bodyAlive      = `{"metadata":{"name":"demo","uid":"uid-1"}}`
	bodyOtherUID   = `{"metadata":{"name":"demo","uid":"uid-2"}}`
	bodyNotFound   = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","details":{"name":"demo","group":"krop.opendefense.cloud","kind":"kubernetesclusters"},"code":404}`
	bodyNotFoundX  = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","details":{"name":"other"},"code":404}`
	bodyListEmpty  = `{"kind":"KubernetesClusterList","apiVersion":"krop.opendefense.cloud/v1alpha1","metadata":{},"items":[]}`
	bodyListHasUID = `{"kind":"KubernetesClusterList","apiVersion":"krop.opendefense.cloud/v1alpha1","metadata":{},"items":[{"metadata":{"name":"demo","uid":"uid-1"}}]}`
)

func TestClassifyEndpoint(t *testing.T) {
	listOK := listResult{status: http.StatusOK}
	for _, tc := range []struct {
		name string
		get  httpAnswer
		list listResult
		want endpointVerdict
	}{
		{"same UID", httpAnswer{status: 200, body: []byte(bodyAlive)}, listResult{}, epAlive},
		{"other UID", httpAnswer{status: 200, body: []byte(bodyOtherUID)}, listResult{}, epSuperseded},
		{"200 without a UID", httpAnswer{status: 200, body: []byte(`{}`)}, listResult{}, epUnclear},
		{"NotFound for the instance, list without it", httpAnswer{status: 404, body: []byte(bodyNotFound)}, listOK, epGone},
		{"NotFound but the list has it", httpAnswer{status: 404, body: []byte(bodyNotFound)}, listResult{status: 200, hasUID: true}, epUnclear},
		{"NotFound but the list is 404 (restore window)", httpAnswer{status: 404, body: []byte(bodyNotFound)}, listResult{status: 404}, epUnclear},
		{"NotFound but the list failed", httpAnswer{status: 404, body: []byte(bodyNotFound)}, listResult{err: errors.New("reset")}, epUnclear},
		{"404 plain text", httpAnswer{status: 404, body: []byte("404 page not found")}, listOK, epUnclear},
		{"NotFound for another name", httpAnswer{status: 404, body: []byte(bodyNotFoundX)}, listOK, epUnclear},
		{"403", httpAnswer{status: 403}, listResult{}, epNotHere},
		{"500", httpAnswer{status: 500}, listResult{}, epUnclear},
		{"connection error", httpAnswer{err: errors.New("connection refused")}, listResult{}, epUnclear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, reason := classifyEndpoint(tc.get, tc.list, probeTarget); got != tc.want {
				t.Fatalf("classifyEndpoint = %v (%s), want %v", got, reason, tc.want)
			}
		})
	}
}

func TestCombineVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name string
		per  []endpointVerdict
		want Verdict
	}{
		{"no endpoints", nil, VerdictUnproven},
		{"alive wins", []endpointVerdict{epGone, epAlive, epUnclear}, VerdictAlive},
		{"superseded", []endpointVerdict{epSuperseded, epNotHere}, VerdictSuperseded},
		// A 403 can also be the serving shard with broken authz: it vetoes.
		{"gone and 403", []endpointVerdict{epNotHere, epGone}, VerdictUnproven},
		{"gone and unclear", []endpointVerdict{epGone, epUnclear}, VerdictUnproven},
		{"only not here", []endpointVerdict{epNotHere, epNotHere}, VerdictUnproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reasons := make([]string, len(tc.per))
			if got := combineVerdicts(tc.per, reasons); got.Verdict != tc.want {
				t.Fatalf("combineVerdicts = %+v, want %v", got, tc.want)
			}
		})
	}
}

// fakeVW is a virtual workspace endpoint answering get and paginated list.
type fakeVW struct {
	getStatus int
	getBody   string
	// listPages are list bodies; page i>0 is served for continue token "p<i>".
	listStatus int
	listPages  []string
	mu         sync.Mutex
	paths      []string
}

func (f *fakeVW) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.paths = append(f.paths, r.URL.Path)
	f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if strings.HasSuffix(r.URL.Path, "/"+probeTarget.Name) {
		w.WriteHeader(f.getStatus)
		_, _ = w.Write([]byte(f.getBody))

		return
	}
	status := f.listStatus
	if status == 0 {
		status = http.StatusOK
	}
	page := 0
	if c := r.URL.Query().Get("continue"); c != "" {
		_, _ = fmt.Sscanf(c, "p%d", &page)
	}
	w.WriteHeader(status)
	if page < len(f.listPages) {
		_, _ = w.Write([]byte(f.listPages[page]))
	}
}

// requests returns a copy of the request paths, taken under the mutex.
func (f *fakeVW) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.paths...)
}

func probeScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := apisv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := apisv1alpha2.AddToScheme(s); err != nil {
		t.Fatal(err)
	}

	return s
}

// proberFor returns a prober whose export slice lists the given endpoint URLs.
func proberFor(t *testing.T, export string, urls ...string) *VirtualWorkspaceProber {
	t.Helper()
	slice := &apisv1alpha1.APIExportEndpointSlice{
		Name: export,
		Spec: apisv1alpha1.APIExportEndpointSliceSpec{APIExport: apisv1alpha1.ExportBindingReference{Name: export}},
	}
	for _, u := range urls {
		slice.Status.APIExportEndpoints = append(slice.Status.APIExportEndpoints, apisv1alpha1.APIExportEndpoint{URL: u})
	}
	cl := fake.NewClientBuilder().WithScheme(probeScheme(t)).WithObjects(slice).WithStatusSubresource(slice).Build()
	if err := cl.Status().Update(context.Background(), slice); err != nil {
		t.Fatal(err)
	}

	return &VirtualWorkspaceProber{ProviderClient: cl, Config: &rest.Config{}}
}

func serve(t *testing.T, vw *fakeVW) string {
	t.Helper()
	srv := httptest.NewServer(vw)
	t.Cleanup(srv.Close)

	return srv.URL
}

func TestVirtualWorkspaceProber(t *testing.T) {
	gone := func() *fakeVW {
		return &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{bodyListEmpty}}
	}
	// unreachable keeps its port for the whole test (a closed server's port can
	// be reused by the next one) and aborts every connection without a response.
	unreachable := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	t.Cleanup(unreachable.Close)
	for _, tc := range []struct {
		name string
		vws  []*fakeVW
		want Verdict
	}{
		{"alive", []*fakeVW{{getStatus: 200, getBody: bodyAlive}}, VerdictAlive},
		{"superseded", []*fakeVW{{getStatus: 200, getBody: bodyOtherUID}}, VerdictSuperseded},
		{"gone", []*fakeVW{gone()}, VerdictGone},
		{"restore window: get and list 404", []*fakeVW{{getStatus: 404, getBody: bodyNotFound, listStatus: 404, listPages: []string{bodyNotFound}}}, VerdictUnproven},
		{"plain 404", []*fakeVW{{getStatus: 404, getBody: "404 page not found", listPages: []string{bodyListEmpty}}}, VerdictUnproven},
		{"404 for another name", []*fakeVW{{getStatus: 404, getBody: bodyNotFoundX, listPages: []string{bodyListEmpty}}}, VerdictUnproven},
		{"403 only", []*fakeVW{{getStatus: 403}}, VerdictUnproven},
		{"403 and gone", []*fakeVW{{getStatus: 403}, gone()}, VerdictUnproven},
		{"deleted export: 500", []*fakeVW{{getStatus: 500}}, VerdictUnproven},
		// Recreated between the get and the list: its children are the new
		// instance's, so this is superseded, never gone.
		{"replacement appears in the control list", []*fakeVW{{getStatus: 404, getBody: bodyNotFound, listPages: []string{
			`{"kind":"KubernetesClusterList","metadata":{},"items":[{"metadata":{"name":"demo","uid":"uid-2"}}]}`,
		}}}, VerdictSuperseded},
		{"paginated list has the instance on page 2", []*fakeVW{{getStatus: 404, getBody: bodyNotFound, listPages: []string{
			`{"kind":"KubernetesClusterList","metadata":{"continue":"p1"},"items":[]}`, bodyListHasUID,
		}}}, VerdictUnproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var urls []string
			for _, vw := range tc.vws {
				urls = append(urls, serve(t, vw))
			}
			got := proberFor(t, probeTarget.Export, urls...).Probe(context.Background(), probeTarget)
			if got.Verdict != tc.want {
				t.Fatalf("Probe = %+v, want %v", got, tc.want)
			}
		})
	}

	// Only a well-formed list proves absence: a 200 that is not a list, or
	// whose items are missing, says nothing about the instance.
	for name, body := range map[string]string{
		"200 that is not a list": `{"message":"upstream unavailable"}`,
		"list without items":     `{"kind":"KubernetesClusterList","metadata":{}}`,
		"page over the byte cap": `{"kind":"KubernetesClusterList","metadata":{},"items":[],"pad":"` + strings.Repeat("x", maxResponseBytes) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{body}}
			if got := proberFor(t, probeTarget.Export, serve(t, vw)).Probe(context.Background(), probeTarget); got.Verdict != VerdictUnproven {
				t.Fatalf("Probe = %+v, want unproven", got)
			}
		})
	}

	t.Run("an oversized page is reported as such", func(t *testing.T) {
		body := `{"kind":"KubernetesClusterList","metadata":{},"items":[],"pad":"` + strings.Repeat("x", maxResponseBytes) + `"}`
		vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{body}}
		if got := proberFor(t, probeTarget.Export, serve(t, vw)).Probe(context.Background(), probeTarget); !strings.Contains(got.Reason, "larger than") {
			t.Fatalf("Probe = %+v, want a reason naming the size limit", got)
		}
	})

	t.Run("gone and unreachable", func(t *testing.T) {
		got := proberFor(t, probeTarget.Export, serve(t, gone()), unreachable.URL).Probe(context.Background(), probeTarget)
		if got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
}

func TestVirtualWorkspaceProber_RequestPaths(t *testing.T) {
	vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{bodyListEmpty}}
	p := proberFor(t, probeTarget.Export, serve(t, vw)+"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud")

	p.Probe(context.Background(), probeTarget)
	paths := vw.requests()
	want := []string{
		"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/namespaces/default/kubernetesclusters/demo",
		"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/namespaces/default/kubernetesclusters",
	}
	if len(paths) != 2 || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("paths = %v, want %v", paths, want)
	}

	t.Run("cluster-scoped instance", func(t *testing.T) {
		vw := &fakeVW{getStatus: 200, getBody: bodyAlive}
		target := probeTarget
		target.Namespace = ""
		proberFor(t, target.Export, serve(t, vw)).Probe(context.Background(), target)
		if paths := vw.requests(); len(paths) != 1 || paths[0] != "/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/kubernetesclusters/demo" {
			t.Fatalf("paths = %v, want no namespace segment", paths)
		}
	})
}

// Without a slice kcp no longer serves the export (blueprint deleted): that is
// unserved, the only verdict the unproven fallback may act on. Everything else
// here is plain unproven.
func TestVirtualWorkspaceProber_NoProofWithoutEndpoints(t *testing.T) {
	t.Run("no slice, no export", func(t *testing.T) {
		p := &VirtualWorkspaceProber{ProviderClient: fake.NewClientBuilder().WithScheme(probeScheme(t)).Build(), Config: &rest.Config{}}
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictUnserved || !strings.Contains(got.Reason, "APIExport") {
			t.Fatalf("Probe = %+v, want unserved for a deleted export", got)
		}
	})
	// kcp can run an export without its default slice; krop cannot serve it
	// then, so its records go stale, but the instances may well exist.
	t.Run("no slice, export exists", func(t *testing.T) {
		export := &apisv1alpha2.APIExport{Name: probeTarget.Export}
		p := &VirtualWorkspaceProber{ProviderClient: fake.NewClientBuilder().WithScheme(probeScheme(t)).WithObjects(export).Build(), Config: &rest.Config{}}
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven while the export exists", got)
		}
	})
	// A partition slice of the same export must not hide the default slice's
	// endpoints: every slice of the export is probed.
	t.Run("an empty partition slice and the default slice", func(t *testing.T) {
		alive := &fakeVW{getStatus: 200, getBody: bodyAlive}
		p := proberFor(t, probeTarget.Export, serve(t, alive))
		empty := &apisv1alpha1.APIExportEndpointSlice{
			Name: "aaa-partition",
			Spec: apisv1alpha1.APIExportEndpointSliceSpec{APIExport: apisv1alpha1.ExportBindingReference{Name: probeTarget.Export}},
		}
		if err := p.ProviderClient.Create(context.Background(), empty); err != nil {
			t.Fatal(err)
		}
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictAlive {
			t.Fatalf("Probe = %+v, want alive from the default slice", got)
		}
	})
	t.Run("slice without endpoints", func(t *testing.T) {
		if got := proberFor(t, probeTarget.Export).Probe(context.Background(), probeTarget); got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
	t.Run("record without instance fields", func(t *testing.T) {
		vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{bodyListEmpty}}
		target := probeTarget
		target.APIVersion = ""
		if got := proberFor(t, target.Export, serve(t, vw)).Probe(context.Background(), target); got.Verdict != VerdictUnproven || len(vw.requests()) != 0 {
			t.Fatalf("Probe = %+v with %d requests, want unproven without any request", got, len(vw.requests()))
		}
	})
	t.Run("slice list fails", func(t *testing.T) {
		noKCP := runtime.NewScheme()
		if err := clientgoscheme.AddToScheme(noKCP); err != nil {
			t.Fatal(err)
		}
		p := &VirtualWorkspaceProber{ProviderClient: fake.NewClientBuilder().WithScheme(noKCP).Build(), Config: &rest.Config{}}
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
}

// probeWithin runs p.Probe and fails the test if it does not return in time.
func probeWithin(t *testing.T, p *VirtualWorkspaceProber, d time.Duration) ProbeResult {
	t.Helper()
	done := make(chan ProbeResult, 1)
	go func() { done <- p.Probe(context.Background(), probeTarget) }()
	select {
	case got := <-done:
		return got
	case <-time.After(d):
		t.Fatalf("Probe did not return within %s", d)

		return ProbeResult{}
	}
}

// A probe never holds the sweeper: an endpoint that repeats its continue token
// and a provider List that never answers both end as unproven.
func TestVirtualWorkspaceProber_Bounded(t *testing.T) {
	t.Run("repeated continue token", func(t *testing.T) {
		vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{
			`{"kind":"KubernetesClusterList","metadata":{"continue":"p0"},"items":[]}`,
		}}
		p := proberFor(t, probeTarget.Export, serve(t, vw))
		if got := probeWithin(t, p, 5*time.Second); got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
	t.Run("stalled provider List", func(t *testing.T) {
		cl := fake.NewClientBuilder().WithScheme(probeScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
				<-ctx.Done()

				return ctx.Err()
			},
		}).Build()
		p := &VirtualWorkspaceProber{ProviderClient: cl, Config: &rest.Config{}, Deadline: 200 * time.Millisecond}
		if got := probeWithin(t, p, 5*time.Second); got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
}

// A slice can reference a same-named export in another workspace
// (spec.export.path). Its endpoints say nothing about this export's instances:
// they are not probed, so they cannot veto a proof or stand in for a missing
// local slice. kcp writes the export's kcp.io/path into its default slice.
func TestVirtualWorkspaceProber_OnlyThisWorkspacesExport(t *testing.T) {
	const here = "root:providers:gcp"
	sliceFor := func(name, path string, urls ...string) *apisv1alpha1.APIExportEndpointSlice {
		s := &apisv1alpha1.APIExportEndpointSlice{
			Name: name,
			Spec: apisv1alpha1.APIExportEndpointSliceSpec{APIExport: apisv1alpha1.ExportBindingReference{Name: probeTarget.Export, Path: path}},
		}
		for _, u := range urls {
			s.Status.APIExportEndpoints = append(s.Status.APIExportEndpoints, apisv1alpha1.APIExportEndpoint{URL: u})
		}

		return s
	}
	prober := func(t *testing.T, slices ...*apisv1alpha1.APIExportEndpointSlice) *VirtualWorkspaceProber {
		t.Helper()
		export := &apisv1alpha2.APIExport{}
		export.SetName(probeTarget.Export)
		export.SetAnnotations(map[string]string{"kcp.io/path": here, "kcp.io/cluster": "1yjnquo3k28269n7"})
		b := fake.NewClientBuilder().WithScheme(probeScheme(t)).WithObjects(export)
		for _, s := range slices {
			b = b.WithObjects(s).WithStatusSubresource(s)
		}
		cl := b.Build()
		for _, s := range slices {
			if err := cl.Status().Update(context.Background(), s); err != nil {
				t.Fatal(err)
			}
		}

		return &VirtualWorkspaceProber{ProviderClient: cl, Config: &rest.Config{}}
	}
	gone := func() string {
		return serve(t, &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{bodyListEmpty}})
	}

	t.Run("a foreign export's 403 does not veto", func(t *testing.T) {
		foreign := &fakeVW{getStatus: 403}
		p := prober(t, sliceFor(probeTarget.Export, here, gone()), sliceFor("foreign", "root:other", serve(t, foreign)))
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictGone || len(foreign.requests()) != 0 {
			t.Fatalf("Probe = %+v with %d requests to the foreign export, want gone without any", got, len(foreign.requests()))
		}
	})
	for _, path := range []string{"", here, "1yjnquo3k28269n7"} {
		t.Run("local reference "+path, func(t *testing.T) {
			if got := prober(t, sliceFor(probeTarget.Export, path, gone())).Probe(context.Background(), probeTarget); got.Verdict != VerdictGone {
				t.Fatalf("Probe = %+v, want gone through the local slice", got)
			}
		})
	}
	t.Run("only a foreign slice", func(t *testing.T) {
		alive := &fakeVW{getStatus: 200, getBody: bodyAlive}
		p := prober(t, sliceFor("foreign", "root:other", serve(t, alive)))
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictUnproven || len(alive.requests()) != 0 {
			t.Fatalf("Probe = %+v with %d foreign requests, want unproven (the export has no slice)", got, len(alive.requests()))
		}
	})
}
