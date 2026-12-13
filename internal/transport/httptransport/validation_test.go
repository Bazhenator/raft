package httptransport

import (
	"net/url"
	"testing"
)

func TestParsePostBody(t *testing.T) {
	cases := []struct {
		body     string
		wantErrs []string // "type@loc"
		value    string
	}{
		{`{"key":"a","value":1}`, nil, `1`},
		{`{"key":"a","value":null}`, nil, `null`},
		{`{"key":"a","value":{"x":[1,"y"]}}`, nil, `{"x":[1,"y"]}`},
		{`{"key":"a","value":[1,2]}`, nil, `[1,2]`},
		{`{"key":"a","value":1e400}`, nil, `1e400`},
		{`{"key":"a","value":123456789012345678901234567890}`, nil, `123456789012345678901234567890`},
		{`{"key":"a"}`, []string{"missing@body.value"}, ``},
		{`{"value":"v"}`, []string{"missing@body.key"}, ``},
		{`{}`, []string{"missing@body.key", "missing@body.value"}, ``},
		{`{"key":5,"value":"v"}`, []string{"string_type@body.key"}, ``},
		{`[1]`, []string{"model_attributes_type@body"}, ``},
		{`{"key":`, []string{"json_invalid@body.7"}, ``},
		{`oops`, []string{"json_invalid@body.0"}, ``},
		{``, []string{"missing@body"}, ``},
	}
	for _, c := range cases {
		in, errs := parsePostBody([]byte(c.body))
		var got []string
		for _, e := range errs {
			loc := ""
			for i, l := range e.Loc {
				if i > 0 {
					loc += "."
				}
				switch v := l.(type) {
				case string:
					loc += v
				case int:
					loc += string(rune('0' + v))
				}
			}
			got = append(got, e.Type+"@"+loc)
		}
		if len(got) != len(c.wantErrs) {
			t.Fatalf("%s: errors %v, want %v", c.body, got, c.wantErrs)
		}
		for i := range got {
			if got[i] != c.wantErrs[i] {
				t.Fatalf("%s: errors %v, want %v", c.body, got, c.wantErrs)
			}
		}
		if c.wantErrs == nil && string(in.Value) != c.value {
			t.Fatalf("%s: value %s, want %s", c.body, in.Value, c.value)
		}
	}
}

func TestParseKeyQuery(t *testing.T) {
	if _, errs := parseKeyQuery(url.Values{}); len(errs) != 1 || errs[0].Type != "missing" {
		t.Fatalf("no key: %+v", errs)
	}
	if _, errs := parseKeyQuery(url.Values{"key": {""}}); len(errs) != 1 || errs[0].Type != "string_too_short" {
		t.Fatalf("empty key: %+v", errs)
	}
	if k, errs := parseKeyQuery(url.Values{"key": {"x"}}); k != "x" || errs != nil {
		t.Fatalf("key x: %q %+v", k, errs)
	}
}
