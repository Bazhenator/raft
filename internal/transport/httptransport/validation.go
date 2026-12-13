package httptransport

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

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

// parsePostBody checks HashtablePostInput: an object with "key" (string) and "value"
// (any JSON, null included). Both fields are required.
func parsePostBody(body []byte) (models.KeyValue, []validationError) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return models.KeyValue{}, []validationError{missing("body")}
	}

	// UseNumber: numbers stay as text, so any size is accepted (1e400, 40-digit integers)
	// and stored exactly as sent, not rounded to float64.
	var raw any
	var syntax json.RawMessage
	err := json.Unmarshal(body, &syntax) // syntax only: no number conversion, exact error offset
	if err == nil {
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.UseNumber()
		err = dec.Decode(&raw)
	}
	if err != nil {
		pos := 0
		var se *json.SyntaxError
		if errors.As(err, &se) {
			// Go points after the bad character, Python (FastAPI) at it; at the end of input both point at the end
			pos = int(se.Offset)
			if pos > 0 && pos <= len(body) && se.Error() != "unexpected end of JSON input" {
				pos--
			}
		}
		return models.KeyValue{}, []validationError{{
			Loc: []any{"body", pos}, Msg: "JSON decode error", Type: "json_invalid",
			Input: map[string]any{}, Ctx: map[string]any{"error": err.Error()},
		}}
	}

	obj, ok := raw.(map[string]any)
	if !ok {
		return models.KeyValue{}, []validationError{{
			Loc: []any{"body"}, Msg: "Input should be a valid dictionary or object to extract fields from",
			Type: "model_attributes_type", Input: raw,
		}}
	}

	var fields map[string]json.RawMessage
	_ = json.Unmarshal(body, &fields) // can't fail: body is a valid JSON object

	var (
		in   models.KeyValue
		errs []validationError
	)
	if k, ok := obj["key"]; !ok {
		errs = append(errs, missing("body", "key"))
	} else if s, ok := k.(string); !ok {
		errs = append(errs, validationError{Loc: []any{"body", "key"}, Msg: "Input should be a valid string", Type: "string_type", Input: k})
	} else {
		in.Key = s
	}

	if v, ok := fields["value"]; !ok {
		errs = append(errs, missing("body", "value"))
	} else {
		in.Value = v // stored exactly as sent
	}
	return in, errs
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
