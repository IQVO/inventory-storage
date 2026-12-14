package http

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// A stow into a location facility-layout has out of service is a 409 the
// caller may retry once the location returns (ADR 0060): RETRYABLE, never
// FINAL, because a FINAL answer would be replayed for the key's retention.
func TestLocationOutOfServiceIsARetryableConflict(t *testing.T) {
	err := fmt.Errorf("stow: %w", usecases.ErrLocationOutOfService)
	if got := statusFor(err); got != http.StatusConflict {
		t.Fatalf("status = %d, want 409", got)
	}
	info := problemFor(err)
	if info.slug != "location-out-of-service" || info.title != "The location is out of service" || info.class != classRetryable {
		t.Fatalf("problem = %+v", info)
	}
}
