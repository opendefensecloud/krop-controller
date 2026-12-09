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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	apisv1alpha1 "github.com/kcp-dev/sdk/apis/apis/v1alpha1"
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

// listPageSize is the page size of the control list.
const listPageSize = 500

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

	once    sync.Once
	http    *http.Client
	httpErr error
}

// Probe returns the combined verdict of all endpoints.
func (p *VirtualWorkspaceProber) Probe(ctx context.Context, t ProbeTarget) ProbeResult {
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
			list = listAll(ctx, hc, base, t.UID)
		}
		v, why := classifyEndpoint(get, list, t)
		per[i], reasons[i] = v, "endpoint "+u+": "+why
	}

	return combineVerdicts(per, reasons)
}

// endpoints returns the URLs of the export's endpoint slice, or the verdict
// when there are none: unserved when the slice does not exist (ProviderClient
// must be uncached, or a cold cache would look like a deleted blueprint),
// unproven otherwise.
func (p *VirtualWorkspaceProber) endpoints(ctx context.Context, export string) ([]string, *ProbeResult) {
	var slices apisv1alpha1.APIExportEndpointSliceList
	if err := p.ProviderClient.List(ctx, &slices); err != nil {
		return nil, &ProbeResult{VerdictUnproven, "listing endpoint slices: " + err.Error()}
	}
	for i := range slices.Items {
		if slices.Items[i].Spec.APIExport.Name != export {
			continue
		}
		var urls []string
		for _, e := range slices.Items[i].Status.APIExportEndpoints {
			if e.URL != "" {
				urls = append(urls, e.URL)
			}
		}
		if len(urls) == 0 {
			return nil, &ProbeResult{VerdictUnproven, "the endpoint slice of export " + export + " has no endpoints"}
		}

		return urls, nil
	}

	return nil, &ProbeResult{VerdictUnserved, "no endpoint slice for export " + export + " (blueprint deleted?)"}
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
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return httpAnswer{err: err}
	}

	return httpAnswer{status: resp.StatusCode, body: body}
}

// listAll lists every page of base and reports whether uid is among the items.
func listAll(ctx context.Context, hc *http.Client, base, uid string) listResult {
	cont := ""
	for {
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
			Metadata metav1.ListMeta `json:"metadata"`
			Items    []struct {
				Metadata metav1.ObjectMeta `json:"metadata"`
			} `json:"items"`
		}
		if err := json.Unmarshal(a.body, &page); err != nil {
			return listResult{err: fmt.Errorf("decoding list: %w", err)}
		}
		for _, item := range page.Items {
			if string(item.Metadata.UID) == uid {
				return listResult{status: http.StatusOK, hasUID: true}
			}
		}
		if page.Metadata.Continue == "" {
			return listResult{status: http.StatusOK}
		}
		cont = page.Metadata.Continue
	}
}

// endpointVerdict is what one endpoint says about the instance.
type endpointVerdict int

const (
	epUnclear endpointVerdict = iota
	epAlive
	epSuperseded
	epGone
	// epNotHere: the endpoint does not serve the consumer's cluster (403). It
	// is also what broken credentials look like, so it never proves anything.
	epNotHere
)

// classifyEndpoint classifies one endpoint's answers. list is only consulted
// for a NotFound get.
func classifyEndpoint(get httpAnswer, list listResult, t ProbeTarget) (endpointVerdict, string) {
	switch {
	case get.err != nil:
		return epUnclear, "get: " + get.err.Error()
	case get.status == http.StatusForbidden:
		return epNotHere, "403, the endpoint does not serve the cluster"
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
	}

	return epGone, "NotFound, and the list of its resource does not contain it"
}

// combineVerdicts combines the endpoints' verdicts: alive if any endpoint has
// the instance, superseded if any has another of its name, gone only if at
// least one endpoint proves it gone and every other one does not serve the
// cluster, unproven otherwise.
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
	if why, ok := pick(epGone); ok {
		return ProbeResult{VerdictGone, why}
	}
	if len(per) == 0 {
		return ProbeResult{VerdictUnproven, "no endpoints"}
	}

	return ProbeResult{VerdictUnproven, "no endpoint serves the cluster (403)"}
}
