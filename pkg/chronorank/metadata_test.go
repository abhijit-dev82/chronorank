package chronorank_test

import (
	"encoding/json"
	"testing"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
)

func TestMetadataObjectAndEntryWireFormat(t *testing.T) {
	in := []byte(`{"name":"upload","details":{"rack":9007199254740993,"ports":[80,443]}}`)
	value, err := chronorank.ParseMetadata(in)
	if err != nil {
		t.Fatal(err)
	}
	in[0] = '!'
	value.Bytes()[0] = '!'
	const canonical = `{"details":{"ports":[80,443],"rack":9007199254740993},"name":"upload"}`
	if string(value.Bytes()) != canonical {
		t.Fatalf("metadata changed: %s", value.Bytes())
	}
	for _, invalid := range []string{"null", "3", "[]", "{}{}", "{", string([]byte{0xff})} {
		if _, err := chronorank.ParseMetadata([]byte(invalid)); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
	for _, tc := range []struct {
		value chronorank.Metadata
		json  string
	}{
		{chronorank.Metadata{}, `{"Key":"a","Score":5}`},
		{value, `{"Key":"a","Score":5,"metadata":` + canonical + `}`},
	} {
		entry := chronorank.RankEntry[int64]{Key: "a", Score: 5, Metadata: tc.value}
		encoded, err := json.Marshal(entry)
		if err != nil || string(encoded) != tc.json {
			t.Fatalf("encoded %s, %v", encoded, err)
		}
		var decoded chronorank.RankEntry[int64]
		if err := json.Unmarshal(encoded, &decoded); err != nil || decoded != entry {
			t.Fatalf("round trip: %+v, %v", decoded, err)
		}
	}
}
