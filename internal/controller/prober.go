// Copyright BWI GmbH and krop-controller contributors
// SPDX-License-Identifier: Apache-2.0

package controller

// The prober answers one question for the orphan sweeper: is this instance
// provably gone? It asks kcp itself, through the export's virtual workspace,
// because the sweeper has no access to consumer workspaces. Only a definite
// answer counts as proof; anything else (403, 5xx, timeouts, a missing export
// or endpoint slice) leaves the instance unproven (ADR 0016).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/kcp-dev/logicalcluster/v3"
	apisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
	apisv1alpha2 "github.com/kcp-dev/sdk/apis/apis/v1alpha2"
	kcpcore "github.com/kcp-dev/sdk/apis/core"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ProbeTarget identifies an instance for the sweeper's proof (ADR 0016): the
// export that serves it, the consumer's logical cluster, and the instance.
type ProbeTarget struct {
	// Export is the APIExport name, "<plural>.<group>".
	Export string
	// Cluster is the consumer's logical cluster.
	Cluster string
	// APIVersion is the instance's "<group>/<version>".
	APIVersion string
	// Namespace is "" for a cluster-scoped instance.
	Namespace string
	Name      string
	UID       string
}

// identified reports whether the target names an instance kcp can be asked
// about. Records written before ADR 0016 do not.
func (t ProbeTarget) identified() bool {
	return t.APIVersion != "" && t.Name != "" && t.Cluster != ""
}

// Verdict is what kcp says about an instance.
type Verdict string

const (
	// VerdictAlive: an endpoint returned the instance.
	VerdictAlive Verdict = "alive"
	// VerdictSuperseded: an endpoint returned an instance of the same name
	// with another UID. The old instance is gone, but its children now belong
	// to the new one (they are named after the instance), so only the record
	// may go.
	VerdictSuperseded Verdict = "superseded"
	// VerdictGone: the instance is proven gone.
	VerdictGone Verdict = "gone"
	// VerdictUnproven: kcp gave no definite answer.
	VerdictUnproven Verdict = "unproven"
	// VerdictUnserved: kcp no longer serves the instance's API: the provider
	// workspace answers, but the export has no endpoint slice (the blueprint was
	// deleted). Nothing proves the instance gone, but no outage looks like this
	// either, so the unproven fallback may act on it (ADR 0016).
	VerdictUnserved Verdict = "unserved"
)

// ProbeResult is a verdict and a short reason for the log.
type ProbeResult struct {
	Verdict Verdict
	Reason  string
}

// InstanceProber asks kcp whether an instance still exists.
type InstanceProber interface {
	Probe(ctx context.Context, t ProbeTarget) ProbeResult
}

// defaultProbeTimeout bounds each request to an endpoint.
const defaultProbeTimeout = 10 * time.Second

// defaultProbeDeadline bounds a whole probe, so a stalled provider List or an
// endpoint that never ends its list cannot hold the sweeper.
const defaultProbeDeadline = time.Minute

// maxListPages bounds the control list; reaching it is unclear.
const maxListPages = 1000

// listPageSize is the page size of the control list, small enough that a page
// of large objects stays below maxResponseBytes.
const listPageSize = 100

// VirtualWorkspaceProber probes every endpoint of the export's
// APIExportEndpointSlice, uncached. At each endpoint it gets the instance and,
// when that is NotFound, lists the resource in the consumer's cluster as a
// control: kcp answers 404 for a short while after a deleted export is
// restored, and then the list fails too (ADR 0016).
type VirtualWorkspaceProber struct {
	// ProviderClient reads APIExportEndpointSlices in the provider workspace.
	ProviderClient client.Client
	// Config holds krop's kcp credentials; the host is taken from each
	// endpoint URL.
	Config *rest.Config
	// Timeout bounds each request; zero means 10s.
	Timeout time.Duration
	// Deadline bounds a whole probe; zero means 1m.
	Deadline time.Duration

	once    sync.Once
	http    *http.Client
	httpErr error
}

// Probe returns the combined verdict of all endpoints.
func (p *VirtualWorkspaceProber) Probe(ctx context.Context, t ProbeTarget) ProbeResult {
	deadline := p.Deadline
	if deadline == 0 {
		deadline = defaultProbeDeadline
	}
	ctx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	gv, err := schema.ParseGroupVersion(t.APIVersion)
	if !t.identified() || err != nil {
		return ProbeResult{VerdictUnproven, "the record does not identify the instance (written before ADR 0016?)"}
	}
	plural, group, ok := strings.Cut(t.Export, ".")
	if !ok || group != gv.Group {
		return ProbeResult{VerdictUnproven, fmt.Sprintf("export %q does not serve %s", t.Export, t.APIVersion)}
	}
	urls, none := p.endpoints(ctx, t.Export)
	if none != nil {
		return *none
	}
	hc, err := p.httpClient()
	if err != nil {
		return ProbeResult{VerdictUnproven, "building the HTTP client: " + err.Error()}
	}

	per := make([]endpointVerdict, len(urls))
	reasons := make([]string, len(urls))
	for i, u := range urls {
		base := strings.TrimSuffix(u, "/") + "/clusters/" + t.Cluster + "/apis/" + gv.Group + "/" + gv.Version
		if t.Namespace != "" {
			base += "/namespaces/" + t.Namespace
		}
		base += "/" + plural
		get := fetch(ctx, hc, base+"/"+t.Name)
		var list listResult
		if get.err == nil && get.status == http.StatusNotFound {
			list = listAll(ctx, hc, base, t)
		}
		v, why := classifyEndpoint(get, list, t)
		per[i], reasons[i] = v, "endpoint "+u+": "+why
	}

	return combineVerdicts(per, reasons)
}

// endpoints returns the URLs of every endpoint slice of the export (the
// default slice and any partition slices), or the verdict when there are none.
// A slice counts only if it references this workspace's export: a slice can
// point at a same-named export in another workspace, whose endpoints say
// nothing about this one. Only a deleted export without a slice is unserved
// (the blueprint was deleted); kcp can run an export without its default slice,
// and its instances may exist then, so that is unproven. While the export is
// gone, any slice of its name counts, so nothing is unserved by mistake.
// ProviderClient must be uncached, or a cold cache would look like a deleted
// export.
func (p *VirtualWorkspaceProber) endpoints(ctx context.Context, export string) ([]string, *ProbeResult) {
	exp := &apisv1alpha2.APIExport{}
	if err := p.ProviderClient.Get(ctx, client.ObjectKey{Name: export}, exp); apierrors.IsNotFound(err) {
		exp = nil
	} else if err != nil {
		return nil, &ProbeResult{VerdictUnproven, "getting the APIExport " + export + ": " + err.Error()}
	}
	var slices apisv1alpha1.APIExportEndpointSliceList
	if err := p.ProviderClient.List(ctx, &slices); err != nil {
		return nil, &ProbeResult{VerdictUnproven, "listing endpoint slices: " + err.Error()}
	}
	found := false
	var urls []string
	seen := map[string]bool{}
	for i := range slices.Items {
		ref := slices.Items[i].Spec.APIExport
		if ref.Name != export || (exp != nil && !referencesLocally(ref.Path, exp)) {
			continue
		}
		found = true
		for _, e := range slices.Items[i].Status.APIExportEndpoints {
			if e.URL != "" && !seen[e.URL] {
				seen[e.URL] = true
				urls = append(urls, e.URL)
			}
		}
	}
	switch {
	case len(urls) > 0:
		return urls, nil
	case found:
		return nil, &ProbeResult{VerdictUnproven, "the endpoint slices of export " + export + " have no endpoints"}
	case exp == nil:
		return nil, &ProbeResult{VerdictUnserved, "the APIExport " + export + " and its endpoint slice are gone (blueprint deleted?)"}
	}

	return nil, &ProbeResult{VerdictUnproven, "the APIExport " + export + " exists but has no endpoint slice"}
}

// referencesLocally reports whether a slice's export path points at exp's own
// workspace: empty (the slice's workspace), its path, or its cluster name.
func referencesLocally(path string, exp *apisv1alpha2.APIExport) bool {
	return path == "" || path == exp.GetAnnotations()[kcpcore.LogicalClusterPathAnnotationKey] || path == logicalcluster.From(exp).String()
}

func (p *VirtualWorkspaceProber) httpClient() (*http.Client, error) {
	p.once.Do(func() {
		cfg := rest.CopyConfig(p.Config)
		cfg.Timeout = p.Timeout
		if cfg.Timeout == 0 {
			cfg.Timeout = defaultProbeTimeout
		}
		p.http, p.httpErr = rest.HTTPClientFor(cfg)
	})

	return p.http, p.httpErr
}

// httpAnswer is one HTTP response, or the error that prevented it.
type httpAnswer struct {
	err    error
	status int
	body   []byte
}

// listResult is the outcome of a paginated list: the status of the first
// failing page (or 200), whether any page held the instance's UID, or an error
// (transport or undecodable body).
type listResult struct {
	err    error
	status int
	hasUID bool
	// replacedBy is the UID of another object with the instance's name.
	replacedBy string
}

// maxResponseBytes bounds a response body read into memory.
const maxResponseBytes = 16 << 20

func fetch(ctx context.Context, hc *http.Client, u string) httpAnswer {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return httpAnswer{err: err}
	}
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return httpAnswer{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return httpAnswer{err: err}
	}
	if len(body) > maxResponseBytes {
		return httpAnswer{err: fmt.Errorf("response larger than %d bytes", maxResponseBytes)}
	}

	return httpAnswer{status: resp.StatusCode, body: body}
}

// listAll lists every page of base and reports whether the instance, or another
// object with its name, is among the items.
func listAll(ctx context.Context, hc *http.Client, base string, t ProbeTarget) listResult {
	cont := ""
	seen := map[string]bool{}
	for range maxListPages {
		q := url.Values{"limit": {fmt.Sprint(listPageSize)}}
		if cont != "" {
			q.Set("continue", cont)
		}
		a := fetch(ctx, hc, base+"?"+q.Encode())
		if a.err != nil {
			return listResult{err: a.err}
		}
		if a.status != http.StatusOK {
			return listResult{status: a.status}
		}
		var page struct {
			Kind     string          `json:"kind"`
			Metadata metav1.ListMeta `json:"metadata"`
			Items    *[]struct {
				Metadata metav1.ObjectMeta `json:"metadata"`
			} `json:"items"`
		}
		if err := json.Unmarshal(a.body, &page); err != nil {
			return listResult{err: fmt.Errorf("decoding list: %w", err)}
		}
		// Only a well-formed list says anything about absence.
		if !strings.HasSuffix(page.Kind, "List") || page.Items == nil {
			return listResult{err: fmt.Errorf("the 200 response is not a list (kind %q)", page.Kind)}
		}
		for _, item := range *page.Items {
			switch {
			case string(item.Metadata.UID) == t.UID:
				return listResult{status: http.StatusOK, hasUID: true}
			case item.Metadata.Name == t.Name:
				return listResult{status: http.StatusOK, replacedBy: string(item.Metadata.UID)}
			}
		}
		if page.Metadata.Continue == "" {
			return listResult{status: http.StatusOK}
		}
		if seen[page.Metadata.Continue] {
			return listResult{err: errors.New("the list repeats its continue token")}
		}
		seen[page.Metadata.Continue] = true
		cont = page.Metadata.Continue
	}

	return listResult{err: fmt.Errorf("the list has more than %d pages", maxListPages)}
}

// endpointVerdict is what one endpoint says about the instance.
type endpointVerdict int

const (
	epUnclear endpointVerdict = iota
	epAlive
	epSuperseded
	epGone
	// epNotHere: a 403. A shard that does not serve the consumer's cluster
	// answers it, but so does the serving shard with broken authz, so it vetoes
	// proof like an unclear answer.
	epNotHere
)

// classifyEndpoint classifies one endpoint's answers. list is only consulted
// for a NotFound get.
func classifyEndpoint(get httpAnswer, list listResult, t ProbeTarget) (endpointVerdict, string) {
	switch {
	case get.err != nil:
		return epUnclear, "get: " + get.err.Error()
	case get.status == http.StatusForbidden:
		return epNotHere, "403 (the endpoint does not serve the cluster, or krop is not allowed to read it)"
	case get.status == http.StatusOK:
		var obj struct {
			Metadata metav1.ObjectMeta `json:"metadata"`
		}
		if err := json.Unmarshal(get.body, &obj); err != nil || obj.Metadata.UID == "" {
			return epUnclear, "200 without an object UID"
		}
		if string(obj.Metadata.UID) == t.UID {
			return epAlive, "the instance exists"
		}

		return epSuperseded, "an instance of the same name has UID " + string(obj.Metadata.UID)
	case get.status != http.StatusNotFound:
		return epUnclear, fmt.Sprintf("get: %d", get.status)
	}

	var status metav1.Status
	if err := json.Unmarshal(get.body, &status); err != nil || status.Reason != metav1.StatusReasonNotFound ||
		status.Details == nil || status.Details.Name != t.Name {
		return epUnclear, "404 without a NotFound status for the instance"
	}
	switch {
	case list.err != nil:
		return epUnclear, "NotFound, but the control list failed: " + list.err.Error()
	case list.status != http.StatusOK:
		return epUnclear, fmt.Sprintf("NotFound, but the control list answered %d", list.status)
	case list.hasUID:
		return epUnclear, "NotFound, but the control list contains the instance"
	case list.replacedBy != "":
		return epSuperseded, "NotFound, but the control list has an instance of the same name with UID " + list.replacedBy
	}

	return epGone, "NotFound, and the list of its resource does not contain it"
}

// combineVerdicts combines the endpoints' verdicts: alive if any endpoint has
// the instance, superseded if any has another of its name, gone only if every
// endpoint proves it gone, unproven otherwise. A 403 vetoes proof: it may hide
// the instance on the serving shard.
func combineVerdicts(per []endpointVerdict, reasons []string) ProbeResult {
	pick := func(v endpointVerdict) (string, bool) {
		for i, x := range per {
			if x == v {
				return reasons[i], true
			}
		}

		return "", false
	}
	if why, ok := pick(epAlive); ok {
		return ProbeResult{VerdictAlive, why}
	}
	if why, ok := pick(epSuperseded); ok {
		return ProbeResult{VerdictSuperseded, why}
	}
	if why, ok := pick(epUnclear); ok {
		return ProbeResult{VerdictUnproven, why}
	}
	if why, ok := pick(epNotHere); ok {
		return ProbeResult{VerdictUnproven, why}
	}
	if why, ok := pick(epGone); ok {
		return ProbeResult{VerdictGone, why}
	}

	return ProbeResult{VerdictUnproven, "no endpoints"}
}
