package emitter

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/wehubfusion/Argus/pkg/event"
)

// Directions of a node document and its files.
const (
	DirectionInput  = "input"
	DirectionOutput = "output"
)

// DocumentTarget names the node document to write.
type DocumentTarget struct {
	WorkflowID string
	RunID      string
	NodeID     string
	// Direction is DirectionInput or DirectionOutput.
	Direction string
}

// DocumentWriter writes a node's input or output document into the run's own files and returns
// its reference. With one set, the lifecycle emitters send that reference
// instead of a copy of the payload.
type DocumentWriter interface {
	WriteDocument(ctx context.Context, target DocumentTarget, data []byte) (event.FileRef, error)
}

// maxFileScanDepth bounds the walk over a document looking for file references.
const maxFileScanDepth = 16

// ScanFiles returns every file reference ({"$file":{...}}, alone or as a files list item) in a
// JSON document, keyed by its JSON pointer, in document order. A document that is not JSON has none.
func ScanFiles(data []byte, direction string) []event.PortFile {
	if !mayHoldFileKey(data) || !json.Valid(data) {
		return nil
	}
	s := fileScanner{b: data, direction: direction}
	s.value(0)
	if s.bad || len(s.out) == 0 {
		return nil
	}
	return s.out
}

// parseFileRef reads the object under "$file". A reference needs a path; the rest is optional.
func parseFileRef(v interface{}) (event.FileRef, bool) {
	m, ok := v.(map[string]interface{})
	if !ok {
		return event.FileRef{}, false
	}
	path, _ := m["path"].(string)
	if strings.TrimSpace(path) == "" {
		return event.FileRef{}, false
	}
	ref := event.FileRef{Path: path}
	if n, ok := m["size"].(float64); ok {
		ref.Size = int64(n)
	}
	ref.ContentType, _ = m["contentType"].(string)
	ref.FileName, _ = m["fileName"].(string)
	if n, ok := m["records"].(float64); ok {
		r := int64(n)
		ref.Records = &r
	}
	return ref, true
}

func escapePointer(k string) string {
	return strings.ReplaceAll(strings.ReplaceAll(k, "~", "~0"), "/", "~1")
}

// documentPayload writes data as the node's document and returns the payload that points at it,
// with the files found in it.
func documentPayload(ctx context.Context, w DocumentWriter, target DocumentTarget, data []byte) (*event.Payload, error) {
	ref, err := w.WriteDocument(ctx, target, data)
	if err != nil {
		return nil, err
	}
	return &event.Payload{Document: &ref, Files: ScanFiles(data, target.Direction)}, nil
}
