package safeerr_test

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/inventory-storage/internal/adapters/kafka/safeerr"
)

const secret = "jane.doe@example.com"

func event(t *testing.T, data string) ce.Event {
	t.Helper()
	e := ce.New()
	if err := e.SetData(ce.ApplicationJSON, []byte(data)); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestDataAsNeverQuotesThePayload(t *testing.T) {
	var out struct {
		Quantity int       `json:"quantity"`
		At       time.Time `json:"at"`
	}
	cases := map[string]string{
		"type":   `{"quantity":"` + secret + `"}`,
		"syntax": `{"owner":"` + secret + `",`,
		"time":   `{"at":"` + secret + `"}`,
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			err := safeerr.DataAs(event(t, data), &out)
			if !errors.Is(err, safeerr.ErrUndecodableData) {
				t.Fatalf("err = %v, want ErrUndecodableData", err)
			}
			if strings.Contains(err.Error(), "jane") {
				t.Fatalf("error quotes the payload: %v", err)
			}
		})
	}
}

func TestDataAsDecodes(t *testing.T) {
	var out struct {
		SKU string `json:"sku"`
	}
	if err := safeerr.DataAs(event(t, `{"sku":"A"}`), &out); err != nil || out.SKU != "A" {
		t.Fatalf("out = %+v, err = %v", out, err)
	}
}

func TestDecodeKeepsTheSentinelAndQuotesNothing(t *testing.T) {
	_, err := safeerr.Decode([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t","time":"` + secret + `"}`))
	if !errors.Is(err, cloudevents.ErrNotCloudEvent) {
		t.Fatalf("err = %v, want ErrNotCloudEvent", err)
	}
	if strings.Contains(err.Error(), "jane") {
		t.Fatalf("error quotes the message: %v", err)
	}
}

func TestTextReducesPostgresErrors(t *testing.T) {
	err := fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input syntax: "` + secret + `"`})
	if got := safeerr.Text(err); got != "save: postgres error, SQLSTATE 22P02" {
		t.Fatalf("Text = %q", got)
	}
	if got := safeerr.Text(nil); got != "" {
		t.Fatalf("Text(nil) = %q", got)
	}
}

// Value-quoting causes wrapped in an error, as the consumers do before
// dead-lettering, are described by kind and the wrapping context is kept.
func TestTextRedactsWrappedValueQuotingCauses(t *testing.T) {
	_, badTime := time.Parse(time.RFC3339Nano, "s3cret")
	_, badNumber := strconv.Atoi("s3cret")
	for name, cause := range map[string]error{
		"time":     badTime,
		"number":   badNumber,
		"postgres": &pgconn.PgError{Code: "22P02", Message: `invalid input syntax: "s3cret"`},
	} {
		got := safeerr.Text(fmt.Errorf("gave up after 3 attempts: %w", cause))
		if strings.Contains(got, "s3cret") || !strings.Contains(got, "gave up after 3 attempts") {
			t.Errorf("%s: %q", name, got)
		}
	}
}
