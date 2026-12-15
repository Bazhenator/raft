package httptransport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Bazhenator/raft/internal/models"
)

// Request validation with 422 answers in the same format as FastAPI (HTTPValidationError).

// validationError is one element of "detail" (ValidationError in client_openapi.json).
type validationError struct {
	Loc   []any          `json:"loc"`
	Msg   string         `json:"msg"`
	Type  string         `json:"type"`
	Input any            `json:"input"`
	Ctx   map[string]any `json:"ctx,omitempty"`
}

func writeValidation(w http.ResponseWriter, errs []validationError) {
	writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"detail": errs})
}

// writeDetail answers an error in FastAPI's style: {"detail": "..."}.
func writeDetail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"detail": msg})
}

func missing(loc ...any) validationError {
	return validationError{Loc: loc, Msg: "Field required", Type: "missing"}
}

// body is a request body that is a valid JSON object: obj for type checks
// (numbers kept as json.Number), fields for the exact bytes of each field.
type body struct {
	obj    map[string]any
	fields map[string]json.RawMessage
	errs   []validationError
}

// parseObject checks that raw is a JSON object. On failure it returns the single
// FastAPI error (json_invalid / model_attributes_type / missing body) and ok=false.
func parseObject(raw []byte) (b *body, errs []validationError) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, []validationError{missing("body")}
	}

	// UseNumber: numbers stay as text, so any size is accepted (1e400, 40-digit integers)
	// and stored exactly as sent, not rounded to float64.
	var v any
	var syntax json.RawMessage
	err := json.Unmarshal(raw, &syntax) // syntax only: no number conversion, exact error offset
	if err == nil {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		err = dec.Decode(&v)
	}
	if err != nil {
		pos := 0
		var se *json.SyntaxError
		if errors.As(err, &se) {
			// Go points after the bad character, Python (FastAPI) at it; at the end of input both point at the end
			pos = int(se.Offset)
			if pos > 0 && pos <= len(raw) && se.Error() != "unexpected end of JSON input" {
				pos--
			}
		}
		return nil, []validationError{{
			Loc: []any{"body", pos}, Msg: "JSON decode error", Type: "json_invalid",
			Input: map[string]any{}, Ctx: map[string]any{"error": err.Error()},
		}}
	}

	obj, ok := v.(map[string]any)
	if !ok {
		return nil, []validationError{{
			Loc: []any{"body"}, Msg: "Input should be a valid dictionary or object to extract fields from",
			Type: "model_attributes_type", Input: v,
		}}
	}
	b = &body{obj: obj}
	_ = json.Unmarshal(raw, &b.fields) // can't fail: raw is a valid JSON object
	return b, nil
}

// str reads a required string field with at least minLen characters.
func (b *body) str(name string, minLen int) string {
	v, ok := b.obj[name]
	if !ok {
		b.errs = append(b.errs, missing("body", name))
		return ""
	}
	s, ok := v.(string)
	if !ok {
		b.errs = append(b.errs, validationError{Loc: []any{"body", name}, Msg: "Input should be a valid string", Type: "string_type", Input: v})
		return ""
	}
	if len([]rune(s)) < minLen {
		b.errs = append(b.errs, validationError{
			Loc: []any{"body", name}, Msg: fmt.Sprintf("String should have at least %d character", minLen),
			Type: "string_too_short", Input: s, Ctx: map[string]any{"min_length": minLen},
		})
	}
	return s
}

// json reads a required field of any JSON type (null included), exactly as sent.
func (b *body) json(name string) json.RawMessage {
	v, ok := b.fields[name]
	if !ok {
		b.errs = append(b.errs, missing("body", name))
		return nil
	}
	return v
}

// number reads a required number field with gt < value <= le. Like pydantic in lax mode,
// a numeric string is accepted; true/false are not numbers.
func (b *body) number(name string, gt, le float64) float64 {
	v, ok := b.obj[name]
	if !ok {
		b.errs = append(b.errs, missing("body", name))
		return 0
	}
	loc := []any{"body", name}
	var f float64
	switch x := v.(type) {
	case json.Number:
		f, _ = strconv.ParseFloat(string(x), 64) // out of range gives ±Inf
	case string:
		var err error
		if f, err = strconv.ParseFloat(strings.TrimSpace(x), 64); err != nil {
			b.errs = append(b.errs, validationError{Loc: loc, Msg: "Input should be a valid number, unable to parse string as a number", Type: "float_parsing", Input: v})
			return 0
		}
	default:
		b.errs = append(b.errs, validationError{Loc: loc, Msg: "Input should be a valid number", Type: "float_type", Input: v})
		return 0
	}

	switch {
	case math.IsInf(f, 0) || math.IsNaN(f):
		b.errs = append(b.errs, validationError{Loc: loc, Msg: "Input should be a finite number", Type: "finite_number", Input: v})
	case !(f > gt):
		b.errs = append(b.errs, validationError{
			Loc: loc, Msg: "Input should be greater than " + formatNum(gt), Type: "greater_than", Input: v, Ctx: map[string]any{"gt": gt},
		})
	case !(f <= le):
		b.errs = append(b.errs, validationError{
			Loc: loc, Msg: "Input should be less than or equal to " + formatNum(le), Type: "less_than_equal", Input: v, Ctx: map[string]any{"le": le},
		})
	}
	return f
}

func formatNum(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// parsePostBody checks HashtablePostInput: {"key": string, "value": any JSON, null included}.
func parsePostBody(raw []byte) (models.KeyValue, []validationError) {
	b, errs := parseObject(raw)
	if errs != nil {
		return models.KeyValue{}, errs
	}
	in := models.KeyValue{Key: b.str("key", 0), Value: b.json("value")}
	return in, b.errs
}

// parseCASBody checks HashtableCASInput: {"key": string, "expected": any, "new": any}.
func parseCASBody(raw []byte) (models.CASInput, []validationError) {
	b, errs := parseObject(raw)
	if errs != nil {
		return models.CASInput{}, errs
	}
	in := models.CASInput{Key: b.str("key", 0), Expected: b.json("expected"), New: b.json("new")}
	return in, b.errs
}

// maxTTL is the longest lease: one day, in seconds.
const maxTTL = 86400

// parseLockBody checks LockInput: key and owner_id non-empty, 0 < ttl <= 86400 seconds.
func parseLockBody(raw []byte) (models.LockInput, []validationError) {
	b, errs := parseObject(raw)
	if errs != nil {
		return models.LockInput{}, errs
	}
	in := models.LockInput{Key: b.str("key", 1), OwnerID: b.str("owner_id", 1), TTL: b.number("ttl", 0, maxTTL)}
	return in, b.errs
}

// parseReleaseBody checks ReleaseInput: key and owner_id non-empty.
func parseReleaseBody(raw []byte) (models.ReleaseInput, []validationError) {
	b, errs := parseObject(raw)
	if errs != nil {
		return models.ReleaseInput{}, errs
	}
	in := models.ReleaseInput{Key: b.str("key", 1), OwnerID: b.str("owner_id", 1)}
	return in, b.errs
}

// parseKeyQuery checks the "key" query parameter of GET /query: required, min length 1.
func parseKeyQuery(q url.Values) (string, []validationError) {
	if !q.Has("key") {
		return "", []validationError{missing("query", "key")}
	}
	key := q.Get("key")
	if key == "" {
		return "", []validationError{{
			Loc: []any{"query", "key"}, Msg: "String should have at least 1 character",
			Type: "string_too_short", Input: key, Ctx: map[string]any{"min_length": 1},
		}}
	}
	return key, nil
}
