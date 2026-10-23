package catbird

import (
	"encoding/json"
	"testing"
)

func TestMarshalJSONBKeepsMarkup(t *testing.T) {
	// json.Marshal would send each <, > and & as a six-byte escape such as
	// <, even inside a json.RawMessage. Postgres stores the same value
	// either way, so a round trip through the database cannot catch it.
	want := `{"xml":"<a>b &amp; c</a>"}` + "\n"
	for _, v := range []any{
		json.RawMessage(`{"xml": "<a>b &amp; c</a>"}`),
		map[string]string{"xml": "<a>b &amp; c</a>"},
	} {
		body, err := marshalJSONB(v)
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != want {
			t.Fatalf("marshalJSONB(%T) = %q, want %q", v, body, want)
		}
	}
}
