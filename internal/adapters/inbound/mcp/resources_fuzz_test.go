package mcp

import "testing"

// FuzzParseUsableURI: an accepted URI names a non-empty SKU and rebuilds to the same URI,
// so what a client sends is exactly what was parsed; everything else is an error.
func FuzzParseUsableURI(f *testing.F) {
	for _, s := range []string{"", "inventory://SKU-1/usable", "inventory:///usable", "inventory://a/b/usable", "http://x/usable", "inventory://usable"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, uri string) {
		sku, err := parseUsableURI(uri)
		if err != nil {
			return
		}
		if sku == "" {
			t.Fatalf("parseUsableURI(%q) returned an empty sku without error", uri)
		}
		if rebuilt := usableResourceScheme + sku + usableResourceSuffix; rebuilt != uri {
			t.Fatalf("parseUsableURI(%q) = %q, which rebuilds to %q", uri, sku, rebuilt)
		}
	})
}
