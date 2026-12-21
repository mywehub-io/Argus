package emitter

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/wehubfusion/Argus/pkg/event"
)

const fileKey = "$file"

// mayHoldFileKey reports whether data could hold a "$file" key, spelled out or with escapes. Most
// documents hold none and need no parsing at all.
func mayHoldFileKey(data []byte) bool {
	if bytes.Contains(data, []byte(fileKey)) {
		return true
	}
	for {
		i := bytes.Index(data, []byte(`\u00`))
		if i < 0 || len(data) < i+6 {
			return false
		}
		switch string(data[i+4 : i+6]) {
		case "24", "66", "69", "6c", "6C", "65": // the letters of "$file"
			return true
		}
		data = data[i+4:]
	}
}

// fileScanner walks a valid JSON document for file references without decoding it. It finds what a
// walk over the decoded document finds: the last of several equal keys counts, and a number
// encoding/json refuses makes the document unreadable.
type fileScanner struct {
	b         []byte
	i         int
	direction string
	path      []pathPart
	out       []event.PortFile
	bad       bool
}

// pathPart is one step of the way to a value: an object key's bytes, or a list index.
type pathPart struct {
	key   []byte // between its quotes
	index int    // used when key is nil
}

// member is a key of an open object that already gave files.
type member struct {
	key      string
	from, to int // its files in out
}

func (s *fileScanner) space() {
	for s.i < len(s.b) {
		switch s.b[s.i] {
		case ' ', '\t', '\r', '\n':
			s.i++
		default:
			return
		}
	}
}

// str steps over the string at i and returns the bytes between its quotes.
func (s *fileScanner) str() []byte {
	start := s.i + 1
	i := start
	for {
		n := bytes.IndexByte(s.b[i:], '"')
		end := i + n
		slashes := 0
		for j := end - 1; j >= start && s.b[j] == '\\'; j-- {
			slashes++
		}
		i = end + 1
		if slashes%2 == 0 {
			s.i = i
			return s.b[start:end]
		}
	}
}

// decodeKey is the key as encoding/json decodes it.
func decodeKey(raw []byte) string {
	if bytes.IndexByte(raw, '\\') < 0 && utf8.Valid(raw) {
		return string(raw)
	}
	var k string
	quoted := append(append(append(make([]byte, 0, len(raw)+2), '"'), raw...), '"')
	_ = json.Unmarshal(quoted, &k)
	return k
}

func (s *fileScanner) value(depth int) {
	s.space()
	switch c := s.b[s.i]; c {
	case '{':
		s.object(depth)
	case '[':
		s.array(depth)
	case '"':
		s.str()
	case 't', 'n':
		s.i += len("true")
	case 'f':
		s.i += len("false")
	default:
		s.number()
	}
}

func (s *fileScanner) number() {
	start, exp := s.i, false
	for s.i < len(s.b) {
		c := s.b[s.i]
		if c == 'e' || c == 'E' {
			exp = true
		} else if (c < '0' || c > '9') && c != '-' && c != '+' && c != '.' {
			break
		}
		s.i++
	}
	// Only a number this large can be out of a float64's range.
	if exp || s.i-start > 300 {
		if _, err := strconv.ParseFloat(string(s.b[start:s.i]), 64); err != nil {
			s.bad = true
		}
	}
}

func (s *fileScanner) array(depth int) {
	s.i++
	s.space()
	if s.b[s.i] == ']' {
		s.i++
		return
	}
	for n := 0; ; n++ {
		s.path = append(s.path, pathPart{index: n})
		s.value(depth + 1)
		s.path = s.path[:len(s.path)-1]
		s.space()
		s.i++
		if s.b[s.i-1] == ']' {
			return
		}
	}
}

func (s *fileScanner) object(depth int) {
	start := len(s.out)
	var gave []member // members with files, in case their key comes again
	var ref []byte    // the last "$file" value
	s.i++
	s.space()
	if s.b[s.i] == '}' {
		s.i++
		return
	}
	for {
		s.space()
		raw := s.str()
		s.space()
		s.i++ // the colon
		s.space()

		if len(gave) > 0 {
			gave = s.forget(gave, decodeKey(raw))
		}
		from, valueAt := len(s.out), s.i
		s.path = append(s.path, pathPart{key: raw})
		s.value(depth + 1)
		s.path = s.path[:len(s.path)-1]
		if len(s.out) > from {
			gave = append(gave, member{key: decodeKey(raw), from: from, to: len(s.out)})
		}
		if string(raw) == fileKey || (bytes.IndexByte(raw, '\\') >= 0 && decodeKey(raw) == fileKey) {
			ref = s.b[valueAt:s.i]
		}

		s.space()
		s.i++
		if s.b[s.i-1] == '}' {
			break
		}
	}
	if depth > maxFileScanDepth {
		s.out = s.out[:start]
		return
	}
	if len(ref) == 0 || ref[0] != '{' {
		return
	}
	var v interface{}
	if json.Unmarshal(ref, &v) != nil {
		s.bad = true
		return
	}
	if f, ok := parseFileRef(v); ok {
		s.out = append(s.out[:start], event.PortFile{Key: s.pointer(), Direction: s.direction, File: f})
	}
}

// forget drops the files an earlier member with this key gave: the later one replaces it.
func (s *fileScanner) forget(gave []member, key string) []member {
	for i, m := range gave {
		if m.key != key {
			continue
		}
		n := m.to - m.from
		s.out = append(s.out[:m.from], s.out[m.to:]...)
		gave = append(gave[:i], gave[i+1:]...)
		for j := i; j < len(gave); j++ {
			gave[j].from -= n
			gave[j].to -= n
		}
		return gave
	}
	return gave
}

// pointer is the JSON pointer of the value being read; "/" for the document itself.
func (s *fileScanner) pointer() string {
	if len(s.path) == 0 {
		return "/"
	}
	var b strings.Builder
	for _, p := range s.path {
		b.WriteByte('/')
		if p.key == nil {
			b.WriteString(strconv.Itoa(p.index))
		} else {
			b.WriteString(escapePointer(decodeKey(p.key)))
		}
	}
	return b.String()
}
