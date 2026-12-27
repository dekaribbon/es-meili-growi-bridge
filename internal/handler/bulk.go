package handler

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"es-meili-growi-bridge/internal/elasticsearch"
)

func (h *Handlers) Bulk(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, elasticsearch.NewBadRequest("failed to read request body"))
		return
	}

	operations, err := parseNDJSON(body)
	if err != nil {
		writeError(w, elasticsearch.NewBadRequest("failed to parse NDJSON: "+err.Error()))
		return
	}

	batchReq := &elasticsearch.BulkRequestBody{Operations: operations}

	indexDocs, deleteIDs, indexName := h.bulkTrans.ToMeilisearchOperations(batchReq)

	indexedCount := 0
	deletedCount := 0

	if len(indexDocs) > 0 {
		meiliIdx := resolveIndex(h, indexName)
		if meiliIdx == "" {
			meiliIdx = indexName
		}
		meiliIdx = meiliIndex(h, meiliIdx)
		if err := h.meiliClient.AddDocuments(meiliIdx, indexDocs); err != nil {
			writeError(w, elasticsearch.NewBadRequest("bulk index error: "+err.Error()))
			return
		}
		indexedCount = len(indexDocs)
	}

	if len(deleteIDs) > 0 {
		meiliIdx := resolveIndex(h, indexName)
		if meiliIdx == "" {
			meiliIdx = indexName
		}
		meiliIdx = meiliIndex(h, meiliIdx)
		if err := h.meiliClient.DeleteDocuments(meiliIdx, deleteIDs); err != nil {
			writeError(w, elasticsearch.NewBadRequest("bulk delete error: "+err.Error()))
			return
		}
		deletedCount = len(deleteIDs)
	}

	bulkResp := h.responseTrans.ToESBulkResponse(indexedCount, deletedCount, 0)
	writeJSON(w, http.StatusOK, bulkResp)
}

type bulkAction struct {
	Index *struct {
		Index string `json:"_index"`
		ID    string `json:"_id"`
		Type  string `json:"_type,omitempty"`
	} `json:"index,omitempty"`
	Delete *struct {
		Index string `json:"_index"`
		ID    string `json:"_id"`
		Type  string `json:"_type,omitempty"`
	} `json:"delete,omitempty"`
}

func readLine(r *bufio.Reader) ([]byte, bool, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		if errors.Is(err, io.EOF) {
			if len(line) == 0 {
				return nil, false, nil
			}
			return line, true, nil
		}
		return nil, false, err
	}
	return line, true, nil
}

func parseNDJSON(data []byte) ([]elasticsearch.BulkOperation, error) {
	return parseNDJSONReader(bytes.NewReader(data))
}

func parseNDJSONReader(r io.Reader) ([]elasticsearch.BulkOperation, error) {
	reader := bufio.NewReader(r)
	var operations []elasticsearch.BulkOperation

	for {
		rawLine, ok, err := readLine(reader)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}

		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 {
			continue
		}

		var action bulkAction
		if err := json.Unmarshal(line, &action); err != nil {
			return nil, err
		}

		var op elasticsearch.BulkOperation

		switch {
		case action.Index != nil:
			op.Action = elasticsearch.BulkActionIndex
			op.Index = action.Index.Index
			op.ID = action.Index.ID

			rawDocLine, ok, err := readLine(reader)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, fmt.Errorf("unexpected end of NDJSON after index action")
			}

			docLine := bytes.TrimSpace(rawDocLine)
			if len(docLine) == 0 {
				return nil, fmt.Errorf("unexpected end of NDJSON after index action")
			}

			var doc map[string]interface{}
			if err := json.Unmarshal(docLine, &doc); err != nil {
				return nil, err
			}
			op.Doc = doc

		case action.Delete != nil:
			op.Action = elasticsearch.BulkActionDelete
			op.Index = action.Delete.Index
			op.ID = action.Delete.ID

		default:
			continue
		}

		operations = append(operations, op)
	}

	return operations, nil
}
