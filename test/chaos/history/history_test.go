package history

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func TestJSONLRoundTrip(t *testing.T) {
	recs := []Record{
		{Kind: Dial, Note: "ws://127.0.0.1:1/v1/ws"},
		{Kind: Join, Room: "r", Seq: 0},
		{Kind: Joined, Room: "r", ClientID: "c1", Head: 3, Snapshot: true, Seq: 3, State: map[string][]byte{"k": []byte("v"), "e": {}}},
		{Kind: Event, Room: "r", Seq: 4, ClientID: "c2", ClientSeq: 9, Body: []byte{0x0a, 0x00}, Applied: true, At: 12345},
		{Kind: Confirm, Room: "r", ClientSeq: 1, Seq: 5},
		{Kind: Status, Room: "r", Live: true},
		{Kind: Final, Room: "r", Seq: 5, State: map[string][]byte{"k": []byte("w")}, RoomState: []byte{0x0a, 0x01}},
	}
	var buf bytes.Buffer
	if err := WriteJSONL(&buf, recs); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "\n"); n != len(recs) {
		t.Fatalf("%d lines for %d records", n, len(recs))
	}
	got, err := ReadJSONL(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, recs) {
		t.Fatalf("round trip changed records:\n got %+v\nwant %+v", got, recs)
	}
}

// The TypeScript driver writes these lines by hand, so pin the wire names it must use.
func TestJSONFieldNames(t *testing.T) {
	var buf bytes.Buffer
	_ = WriteJSONL(&buf, []Record{{Kind: Event, Room: "r", Seq: 1, ClientID: "c", ClientSeq: 2, Body: []byte("x"), Applied: true}})
	want := `{"k":"event","room":"r","seq":1,"cid":"c","cseq":2,"body":"eA==","applied":true}` + "\n"
	if buf.String() != want {
		t.Fatalf("got  %s\nwant %s", buf.String(), want)
	}
	buf.Reset()
	_ = WriteJSONL(&buf, []Record{{Kind: Final, Room: "r", Seq: 1, State: map[string][]byte{"k": []byte("v")}, RoomState: []byte("x")}})
	want = `{"k":"final","room":"r","seq":1,"state":{"k":"dg=="},"rs":"eA=="}` + "\n"
	if buf.String() != want {
		t.Fatalf("got  %s\nwant %s", buf.String(), want)
	}
}

func TestReadJSONLRejectsGarbage(t *testing.T) {
	_, err := ReadJSONL(strings.NewReader("{\"k\":\"dial\"}\n\nnot json\n"))
	if err == nil || !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("want a line-3 parse error, got %v", err)
	}
	if _, err := ReadJSONL(strings.NewReader("{\"room\":\"r\"}\n")); err == nil {
		t.Fatal("a record without a kind must be rejected")
	}
}

// ParseRecord fails closed: anything the checker would otherwise skip or misread is an error.
func TestParseRecordIsStrict(t *testing.T) {
	for name, line := range map[string]string{
		"no kind":             `{"room":"r"}`,
		"unknown kind":        `{"k":"bogus","room":"r"}`,
		"misspelt kind":       `{"k":"fatl"}`,
		"capitalised kind":    `{"k":"Event","room":"r","seq":1}`,
		"unknown field":       `{"k":"event","room":"r","sequence":1}`,
		"wrong type":          `{"k":"event","room":"r","seq":"1"}`,
		"trailing data":       `{"k":"dial"} {"k":"dial"}`,
		"truncated":           `{"k":"final","room":"r","se`,
		"event without room":  `{"k":"event","seq":1}`,
		"final without room":  `{"k":"final","seq":1}`,
		"commit without room": `{"k":"commit","cseq":1}`,
	} {
		if rec, err := ParseRecord([]byte(line)); err == nil {
			t.Errorf("%s: %s accepted as %+v", name, line, rec)
		}
	}
	// The records that may legitimately omit their room.
	for _, line := range []string{
		`{"k":"dial","note":"ws://x"}`, `{"k":"drop","code":"1006"}`, `{"k":"note","note":"hi"}`,
		`{"k":"error","code":"INVALID"}`, `{"k":"fatal","code":"INTERNAL","msg":"sdk closed"}`,
	} {
		if _, err := ParseRecord([]byte(line)); err != nil {
			t.Errorf("%s rejected: %v", line, err)
		}
	}
	for _, k := range Kinds {
		if (&Record{Kind: k, Room: "r"}).Validate() != nil {
			t.Errorf("kind %q with a room is not valid", k)
		}
	}
}
