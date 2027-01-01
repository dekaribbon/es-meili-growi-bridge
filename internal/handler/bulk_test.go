package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"es-meili-growi-bridge/internal/config"
	"es-meili-growi-bridge/internal/elasticsearch"
	"es-meili-growi-bridge/internal/meilisearch"
)

func parseNDJSON(data []byte) ([]elasticsearch.BulkOperation, error) {
	return parseNDJSONReader(bytes.NewReader(data))
}

func TestParseNDJSON_LargeDocument(t *testing.T) {
	sizes := []struct {
		name int
		size int
	}{
		{name: 70, size: 70 * 1024},
		{name: 250, size: 250 * 1024},
	}

	for _, tc := range sizes {
		bodyText := strings.Repeat("a", tc.size)
		docBytes, err := json.Marshal(map[string]interface{}{
			"path": "/large-page",
			"body": bodyText,
		})
		if err != nil {
			t.Fatalf("marshal doc (%dKB): %v", tc.name, err)
		}

		var ndjson bytes.Buffer
		ndjson.WriteString(`{"index":{"_index":"growi","_id":"doc-large"}}` + "\n")
		ndjson.Write(docBytes)
		ndjson.WriteByte('\n')

		ops, err := parseNDJSON(ndjson.Bytes())
		if err != nil {
			t.Fatalf("parseNDJSON (%dKB) failed: %v", tc.name, err)
		}
		if len(ops) != 1 {
			t.Fatalf("expected 1 operation (%dKB), got %d", tc.name, len(ops))
		}
		if ops[0].Action != elasticsearch.BulkActionIndex {
			t.Errorf("expected action=%q, got %q", elasticsearch.BulkActionIndex, ops[0].Action)
		}
		if ops[0].Index != "growi" || ops[0].ID != "doc-large" {
			t.Errorf("unexpected metadata: index=%q id=%q", ops[0].Index, ops[0].ID)
		}
		gotBody, ok := ops[0].Doc["body"].(string)
		if !ok || len(gotBody) != tc.size {
			t.Fatalf("expected body length %d, got %d (ok=%v)", tc.size, len(gotBody), ok)
		}
		if gotBody != bodyText {
			t.Errorf("parsed body content mismatch for %dKB document", tc.name)
		}
	}
}

func TestParseNDJSON_LargeActionLine(t *testing.T) {
	longID := strings.Repeat("x", 70*1024)
	actionLine := `{"delete":{"_index":"growi","_id":"` + longID + `"}}` + "\n"

	ops, err := parseNDJSON([]byte(actionLine))
	if err != nil {
		t.Fatalf("parseNDJSON with large action line failed: %v", err)
	}
	if len(ops) != 1 {
		t.Fatalf("expected 1 operation, got %d", len(ops))
	}
	if ops[0].Action != elasticsearch.BulkActionDelete {
		t.Errorf("expected delete action, got %q", ops[0].Action)
	}
	if ops[0].ID != longID {
		t.Errorf("expected id length %d, got %d", len(longID), len(ops[0].ID))
	}
}

func TestParseNDJSON_NoTrailingNewline(t *testing.T) {
	t.Run("index without trailing newline", func(t *testing.T) {
		input := "{\"index\":{\"_index\":\"growi\",\"_id\":\"1\"}}\n{\"title\":\"hello\"}"
		ops, err := parseNDJSON([]byte(input))
		if err != nil {
			t.Fatalf("parseNDJSON failed: %v", err)
		}
		if len(ops) != 1 {
			t.Fatalf("expected 1 operation, got %d", len(ops))
		}
		if ops[0].ID != "1" || ops[0].Doc["title"] != "hello" {
			t.Errorf("unexpected op: %+v", ops[0])
		}
	})

	t.Run("delete without trailing newline", func(t *testing.T) {
		input := `{"delete":{"_index":"growi","_id":"2"}}`
		ops, err := parseNDJSON([]byte(input))
		if err != nil {
			t.Fatalf("parseNDJSON failed: %v", err)
		}
		if len(ops) != 1 {
			t.Fatalf("expected 1 operation, got %d", len(ops))
		}
		if ops[0].Action != elasticsearch.BulkActionDelete || ops[0].ID != "2" {
			t.Errorf("unexpected op: %+v", ops[0])
		}
	})
}

func TestParseNDJSON_IndexDeleteAndBlankLines(t *testing.T) {
	input := strings.Join([]string{
		"",
		"   ",
		`{"index":{"_index":"growi","_id":"doc-1"}}`,
		`{"path":"/page1","body":"content 1"}`,
		"",
		"\t  \r",
		`{"delete":{"_index":"growi","_id":"doc-2"}}`,
		"",
		`{"index":{"_index":"growi","_id":"doc-3"}}`,
		`{"path":"/page3","body":"content 3"}`,
		"   ",
	}, "\n")

	ops, err := parseNDJSON([]byte(input))
	if err != nil {
		t.Fatalf("parseNDJSON failed: %v", err)
	}
	if len(ops) != 3 {
		t.Fatalf("expected 3 operations, got %d", len(ops))
	}

	if ops[0].Action != elasticsearch.BulkActionIndex || ops[0].ID != "doc-1" || ops[0].Doc["path"] != "/page1" {
		t.Errorf("unexpected op[0]: %+v", ops[0])
	}
	if ops[1].Action != elasticsearch.BulkActionDelete || ops[1].ID != "doc-2" {
		t.Errorf("unexpected op[1]: %+v", ops[1])
	}
	if ops[2].Action != elasticsearch.BulkActionIndex || ops[2].ID != "doc-3" || ops[2].Doc["path"] != "/page3" {
		t.Errorf("unexpected op[2]: %+v", ops[2])
	}
}

func TestParseNDJSON_MissingOrEmptyDocLineAfterIndex(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{
			name:  "eof immediately after index action with newline",
			input: "{\"index\":{\"_index\":\"growi\",\"_id\":\"1\"}}\n",
		},
		{
			name:  "eof immediately after index action without newline",
			input: `{"index":{"_index":"growi","_id":"1"}}`,
		},
		{
			name:  "empty doc line after index action",
			input: "{\"index\":{\"_index\":\"growi\",\"_id\":\"1\"}}\n\n",
		},
		{
			name:  "whitespace-only doc line after index action",
			input: "{\"index\":{\"_index\":\"growi\",\"_id\":\"1\"}}\n   \t \n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseNDJSON([]byte(tc.input))
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), "unexpected end of NDJSON after index action") {
				t.Errorf("unexpected error message: %v", err)
			}
		})
	}
}

type errReader struct {
	chunks [][]byte
	err    error
}

func (r *errReader) Read(p []byte) (int, error) {
	if len(r.chunks) > 0 {
		n := copy(p, r.chunks[0])
		r.chunks[0] = r.chunks[0][n:]
		if len(r.chunks[0]) == 0 {
			r.chunks = r.chunks[1:]
		}
		return n, nil
	}
	return 0, r.err
}

func TestParseNDJSONReader_ReadError(t *testing.T) {
	sentinel := errors.New("disk read failure")

	t.Run("error while reading action line", func(t *testing.T) {
		r := &errReader{err: sentinel}
		_, err := parseNDJSONReader(r)
		if !errors.Is(err, sentinel) {
			t.Fatalf("expected error %v, got %v", sentinel, err)
		}
	})

	t.Run("error while reading doc line after index action", func(t *testing.T) {
		r := &errReader{
			chunks: [][]byte{[]byte("{\"index\":{\"_index\":\"growi\",\"_id\":\"1\"}}\n")},
			err:    sentinel,
		}
		_, err := parseNDJSONReader(r)
		if !errors.Is(err, sentinel) {
			t.Fatalf("expected error %v, got %v", sentinel, err)
		}
	})
}

func TestBulkHandler_LargeDocumentEndToEnd(t *testing.T) {
	var receivedDocs []map[string]interface{}
	var receivedPath string

	meiliServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/indexes":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"results":[]}`))
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/indexes/") && strings.HasSuffix(r.URL.Path, "/documents"):
			receivedPath = r.URL.Path
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if err := json.Unmarshal(body, &receivedDocs); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"taskUid":1}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer meiliServer.Close()

	cfg := &config.Config{
		MeilisearchURL: meiliServer.URL,
		ListenAddr:     ":9200",
		LogLevel:       "debug",
	}
	meiliClient := meilisearch.NewClient(cfg.MeilisearchURL, "")
	h := NewHandlers(cfg, meiliClient)
	mux := http.NewServeMux()
	h.Register(mux)

	largeBody := strings.Repeat("GROWIBODY", 10*1024) // 90KB (> 64KB bufio.MaxScanTokenSize)
	docJSON, err := json.Marshal(map[string]interface{}{
		"path": "/docs/large",
		"body": largeBody,
	})
	if err != nil {
		t.Fatalf("marshal document: %v", err)
	}

	var payload bytes.Buffer
	payload.WriteString(`{"index":{"_index":"growi","_id":"page-large-1"}}` + "\n")
	payload.Write(docJSON)
	payload.WriteByte('\n')

	req := httptest.NewRequest(http.MethodPost, "/_bulk", &payload)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var bulkResp elasticsearch.BulkResponse
	if err := json.NewDecoder(rec.Body).Decode(&bulkResp); err != nil {
		t.Fatalf("decode bulk response: %v", err)
	}
	if bulkResp.Errors {
		t.Errorf("expected errors=false, got true")
	}
	if len(bulkResp.Items) != 1 {
		t.Fatalf("expected 1 bulk response item, got %d", len(bulkResp.Items))
	}

	if receivedPath != "/indexes/growi/documents" {
		t.Errorf("expected Meilisearch path /indexes/growi/documents, got %q", receivedPath)
	}
	if len(receivedDocs) != 1 {
		t.Fatalf("expected 1 document sent to Meilisearch, got %d", len(receivedDocs))
	}
	if receivedDocs[0]["id"] != "page-large-1" {
		t.Errorf("expected id='page-large-1', got %v", receivedDocs[0]["id"])
	}
	if receivedDocs[0]["path"] != "/docs/large" {
		t.Errorf("expected path='/docs/large', got %v", receivedDocs[0]["path"])
	}
	gotBody, ok := receivedDocs[0]["body"].(string)
	if !ok || gotBody != largeBody {
		t.Fatalf("expected full %d-byte body in Meilisearch, got %d bytes (ok=%v)", len(largeBody), len(gotBody), ok)
	}
}

func TestBulkHandler_BodyReadError(t *testing.T) {
	meiliServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/indexes" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"results":[]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer meiliServer.Close()

	cfg := &config.Config{
		MeilisearchURL: meiliServer.URL,
		ListenAddr:     ":9200",
		LogLevel:       "debug",
	}
	h := NewHandlers(cfg, meilisearch.NewClient(cfg.MeilisearchURL, ""))
	mux := http.NewServeMux()
	h.Register(mux)

	req := httptest.NewRequest(http.MethodPost, "/_bulk", &errReader{err: errors.New("stream broken")})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400, got %d: %s", rec.Code, rec.Body.String())
	}
}
