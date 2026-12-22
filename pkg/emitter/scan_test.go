package emitter

import (
	"encoding/json"
	"math/rand"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/wehubfusion/Argus/pkg/event"
)

// decodedScan is the reference: a walk over the decoded document.
func decodedScan(data []byte, direction string) []event.PortFile {
	var doc interface{}
	if json.Unmarshal(data, &doc) != nil {
		return nil
	}
	var out []event.PortFile
	var walk func(v interface{}, ptr string, depth int)
	walk = func(v interface{}, ptr string, depth int) {
		if depth > maxFileScanDepth {
			return
		}
		switch t := v.(type) {
		case map[string]interface{}:
			if ref, ok := parseFileRef(t["$file"]); ok {
				if ptr == "" {
					ptr = "/"
				}
				out = append(out, event.PortFile{Key: ptr, Direction: direction, File: ref})
				return
			}
			for k, x := range t {
				walk(x, ptr+"/"+escapePointer(k), depth+1)
			}
		case []interface{}:
			for i, x := range t {
				walk(x, ptr+"/"+strconv.Itoa(i), depth+1)
			}
		}
	}
	walk(doc, "", 0)
	return out
}

func sameFiles(a, b []event.PortFile) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	byKey := func(l []event.PortFile) []event.PortFile {
		l = append([]event.PortFile(nil), l...)
		sort.SliceStable(l, func(i, j int) bool { return l[i].Key < l[j].Key })
		return l
	}
	return reflect.DeepEqual(byKey(a), byKey(b))
}

const oneRef = `{"$file":{"path":"results/w/r/n/a.txt","size":3}}`

var scanCases = []string{
	``, `null`, `1`, `"$file"`, `[]`, `{}`, ` {"a" : ` + oneRef + ` , "b":[ ` + oneRef + ` ,1] } `, oneRef, fileOut,
	`{"a":` + oneRef + `,"a":1}`, `{"a":1,"a":` + oneRef + `}`, `{"a":` + oneRef + `,"b":` + oneRef + `,"\u0061":{"c":` + oneRef + `},"b":2}`,
	`{"$file":{"path":"p"},"$file":3}`, `{"$file":3,"$file":{"path":"p"}}`, `{"$file":{"path":"p","path":""}}`,
	`{"$file":{"path":" ","x":` + oneRef + `}}`, `{"$file":[` + oneRef + `]}`, `{"$file":null,"b":` + oneRef + `}`,
	`{"\u0024file":{"path":"p","size":1.5,"records":2}}`, `{"$\u0066il\u0065":{"path":"p"}}`, `{"$fi\u006Ce":{"path":"p"}}`,
	`{"a/b~c":` + oneRef + `,"":` + oneRef + `,"\"\\":` + oneRef + `,"é\ud800":` + oneRef + "}", "{\"\xff\":" + oneRef + ",\"\ufffd\":1}",
	`{"n":1e999,"a":` + oneRef + `}`, `{"n":-1.5E+10,"a":` + oneRef + `}`, `{"$file":{"path":"p","size":1e999}}`,
	`{"n":` + strings.Repeat("9", 400) + `,"a":` + oneRef + `}`, `{"a":` + oneRef + `} x`, `{"a":` + oneRef, `{"a":"\\","b":` + oneRef + `,"c":"\\\""}`,
	strings.Repeat("[", 16) + oneRef + strings.Repeat("]", 16), strings.Repeat("[", 17) + oneRef + strings.Repeat("]", 17),
	strings.Repeat(`{"$file":`, 15) + oneRef + strings.Repeat("}", 15), strings.Repeat(`{"$file":`, 18) + oneRef + strings.Repeat("}", 18),
	`{"a":"\u003c\u00"}`, `{"a":"\u003c$file"}`, `\u00`,
}

func TestScanFilesMatchesTheDecodedDocument(t *testing.T) {
	check := func(doc string) {
		t.Helper()
		if got, want := ScanFiles([]byte(doc), "input"), decodedScan([]byte(doc), "input"); !sameFiles(got, want) {
			t.Fatalf("%q:\n got %+v\nwant %+v", doc, got, want)
		}
	}
	for _, doc := range scanCases {
		check(doc)
	}
	// Documents built from pieces that nest, repeat keys and break off.
	r := rand.New(rand.NewSource(1))
	keys := []string{`"a"`, `"b"`, `"\u0061"`, `"$file"`, `"\u0024file"`, `"path"`, `"x/y"`}
	leaves := []string{`1`, `1e999`, `"p"`, `""`, `true`, `false`, `null`, oneRef, `{"path":"q","size":2}`, `{}`, `[]`, `"\\\""`}
	var gen func(depth int) string
	gen = func(depth int) string {
		n := r.Intn(4)
		if depth > 5 || r.Intn(4) == 0 {
			return leaves[r.Intn(len(leaves))]
		}
		parts := make([]string, n)
		if r.Intn(3) == 0 {
			for i := range parts {
				parts[i] = gen(depth + 1)
			}
			return "[" + strings.Join(parts, ", ") + "]"
		}
		for i := range parts {
			parts[i] = keys[r.Intn(len(keys))] + ": " + gen(depth+1)
		}
		return "{" + strings.Join(parts, ",") + "}"
	}
	for i := 0; i < 20000; i++ {
		doc := gen(0)
		if r.Intn(20) == 0 && len(doc) > 1 {
			doc = doc[:r.Intn(len(doc))]
		}
		check(doc)
	}
}

// Files come in document order, so the same document always gives the same event.
func TestScanFilesKeepsDocumentOrder(t *testing.T) {
	doc := []byte(`{"z":` + oneRef + `,"a":` + oneRef + `,"m":[` + oneRef + `]}`)
	got := ScanFiles(doc, "output")
	if len(got) != 3 || got[0].Key != "/z" || got[1].Key != "/a" || got[2].Key != "/m/0" {
		t.Fatalf("order: %+v", got)
	}
}

func FuzzScanFiles(f *testing.F) {
	for _, doc := range scanCases {
		f.Add([]byte(doc))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if got, want := ScanFiles(data, "input"), decodedScan(data, "input"); !sameFiles(got, want) {
			t.Fatalf("%q:\n got %+v\nwant %+v", data, got, want)
		}
	})
}
