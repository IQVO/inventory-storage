package mcp

import (
	"context"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// otelhttp records url.full, so the query (model-supplied report filters) is
// set aside above the client span and restored below it.
type queryKey struct{}

type hideQuery struct{ next http.RoundTripper }

// RoundTrip implements http.RoundTripper.
func (t hideQuery) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.RawQuery == "" {
		return t.next.RoundTrip(r)
	}
	out := r.Clone(context.WithValue(r.Context(), queryKey{}, r.URL.RawQuery))
	out.URL.RawQuery = ""
	return t.next.RoundTrip(out)
}

type restoreQuery struct{ next http.RoundTripper }

// RoundTrip implements http.RoundTripper.
func (t restoreQuery) RoundTrip(r *http.Request) (*http.Response, error) {
	q, ok := r.Context().Value(queryKey{}).(string)
	if !ok {
		return t.next.RoundTrip(r)
	}
	out := r.Clone(r.Context())
	out.URL.RawQuery = q
	return t.next.RoundTrip(out)
}

// tracedTransport is otelhttp over base with the query kept off the span.
func tracedTransport(base http.RoundTripper) http.RoundTripper {
	return hideQuery{otelhttp.NewTransport(restoreQuery{base})}
}
