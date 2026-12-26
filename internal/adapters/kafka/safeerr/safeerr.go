// Package safeerr makes consumed-message failures safe to log, to put on a
// span and to send to a dead-letter header. The CloudEvents SDK's DataAs error
// prints the whole payload, and JSON, time and Postgres errors quote values.
package safeerr

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/inventory-storage/internal/adapters/kafka/cloudevents"
)

// ErrUndecodableData marks a CloudEvent whose data does not fit its type.
var ErrUndecodableData = errors.New("undecodable event data")

// Decode is cloudevents.Decode with an error that quotes nothing from the
// message. It still wraps cloudevents.ErrNotCloudEvent.
func Decode(value []byte) (ce.Event, error) {
	e, err := cloudevents.Decode(value)
	if err != nil {
		return e, fmt.Errorf("%w (%s)", cloudevents.ErrNotCloudEvent, describe(err))
	}
	return e, nil
}

// DataAs is e.DataAs with an error naming only the failure's kind, field and
// offset. out must be a non-nil pointer.
func DataAs(e ce.Event, out any) error {
	err := e.DataAs(out)
	if err == nil {
		return nil
	}
	// The SDK formats the payload into its error and hides the cause, so the
	// data is decoded again, into a scratch value, to classify the failure.
	if t := reflect.TypeOf(out); t != nil && t.Kind() == reflect.Pointer {
		if cause := json.Unmarshal(e.Data(), reflect.New(t.Elem()).Interface()); cause != nil {
			err = cause
		}
	}
	return fmt.Errorf("%w: %s", ErrUndecodableData, describe(err))
}

func describe(err error) string {
	var syntax *json.SyntaxError
	var mismatch *json.UnmarshalTypeError
	var badTime *time.ParseError
	switch {
	case errors.As(err, &syntax):
		return fmt.Sprintf("JSON syntax error at offset %d", syntax.Offset)
	case errors.As(err, &mismatch):
		return fmt.Sprintf("field %q is not a %s (offset %d)", mismatch.Field, mismatch.Type, mismatch.Offset)
	case errors.As(err, &badTime):
		return "invalid timestamp"
	default:
		return "invalid content"
	}
}

// Text is err's text for a log line, a span or a dead-letter header: every
// cause that quotes a value (Postgres, JSON, time and number parsing) is
// replaced by a description of its kind, keeping the wrapping context.
func Text(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	replace := func(cause error, desc string) {
		msg = strings.ReplaceAll(msg, cause.Error(), desc)
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		replace(pg, "postgres error, SQLSTATE "+pg.Code)
	}
	var syntax *json.SyntaxError
	if errors.As(err, &syntax) {
		replace(syntax, describe(syntax))
	}
	var mismatch *json.UnmarshalTypeError
	if errors.As(err, &mismatch) {
		replace(mismatch, describe(mismatch))
	}
	var badTime *time.ParseError
	if errors.As(err, &badTime) {
		replace(badTime, describe(badTime))
	}
	var badNumber *strconv.NumError
	if errors.As(err, &badNumber) {
		replace(badNumber, "invalid number")
	}
	return msg
}
