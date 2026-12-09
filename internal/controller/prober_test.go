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

	apisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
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
	bodyListEmpty  = `{"metadata":{},"items":[]}`
	bodyListHasUID = `{"metadata":{},"items":[{"metadata":{"name":"demo","uid":"uid-1"}}]}`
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
		{"gone and not here", []endpointVerdict{epNotHere, epGone}, VerdictGone},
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

func probeScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := apisv1alpha1.AddToScheme(s); err != nil {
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
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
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
		{"403 and gone", []*fakeVW{{getStatus: 403}, gone()}, VerdictGone},
		{"deleted export: 500", []*fakeVW{{getStatus: 500}}, VerdictUnproven},
		{"paginated list has the instance on page 2", []*fakeVW{{getStatus: 404, getBody: bodyNotFound, listPages: []string{
			`{"metadata":{"continue":"p1"},"items":[]}`, bodyListHasUID,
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

	t.Run("gone and unreachable", func(t *testing.T) {
		got := proberFor(t, probeTarget.Export, serve(t, gone()), closed.URL).Probe(context.Background(), probeTarget)
		if got.Verdict != VerdictUnproven {
			t.Fatalf("Probe = %+v, want unproven", got)
		}
	})
}

func TestVirtualWorkspaceProber_RequestPaths(t *testing.T) {
	vw := &fakeVW{getStatus: 404, getBody: bodyNotFound, listPages: []string{bodyListEmpty}}
	p := proberFor(t, probeTarget.Export, serve(t, vw)+"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud")

	p.Probe(context.Background(), probeTarget)
	want := []string{
		"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/namespaces/default/kubernetesclusters/demo",
		"/services/apiexport/root:provider/kubernetesclusters.krop.opendefense.cloud/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/namespaces/default/kubernetesclusters",
	}
	if len(vw.paths) != 2 || vw.paths[0] != want[0] || vw.paths[1] != want[1] {
		t.Fatalf("paths = %v, want %v", vw.paths, want)
	}

	t.Run("cluster-scoped instance", func(t *testing.T) {
		vw := &fakeVW{getStatus: 200, getBody: bodyAlive}
		target := probeTarget
		target.Namespace = ""
		proberFor(t, target.Export, serve(t, vw)).Probe(context.Background(), target)
		if len(vw.paths) != 1 || vw.paths[0] != "/clusters/c1/apis/krop.opendefense.cloud/v1alpha1/kubernetesclusters/demo" {
			t.Fatalf("paths = %v, want no namespace segment", vw.paths)
		}
	})
}

// Without a slice kcp no longer serves the export (blueprint deleted): that is
// unserved, the only verdict the unproven fallback may act on. Everything else
// here is plain unproven.
func TestVirtualWorkspaceProber_NoProofWithoutEndpoints(t *testing.T) {
	t.Run("no slice", func(t *testing.T) {
		p := &VirtualWorkspaceProber{ProviderClient: fake.NewClientBuilder().WithScheme(probeScheme(t)).Build(), Config: &rest.Config{}}
		if got := p.Probe(context.Background(), probeTarget); got.Verdict != VerdictUnserved || !strings.Contains(got.Reason, "endpoint slice") {
			t.Fatalf("Probe = %+v, want unserved for a missing slice", got)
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
		if got := proberFor(t, target.Export, serve(t, vw)).Probe(context.Background(), target); got.Verdict != VerdictUnproven || len(vw.paths) != 0 {
			t.Fatalf("Probe = %+v with %d requests, want unproven without any request", got, len(vw.paths))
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
