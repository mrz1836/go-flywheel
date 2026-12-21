package opsapi

import (
	"bytes"
	_ "embed" // the OpenAPI document is embedded
	"encoding/json"
	"fmt"
	"strings"
)

// openapiDocument is the OpenAPI 3.1 document, generated from the route table
// and the types the routes return (TestOpenAPIDocumentIsCurrent), with "/" as
// its server URL.
//
//go:embed openapi.json
var openapiDocument string //nolint:gochecknoglobals // go:embed requires a package-level variable

// servedDocument is the document with its server URL set to basePath, the path
// the handler is mounted at, so a client generated from it calls the right
// paths.
func servedDocument(basePath string) ([]byte, error) {
	dec := json.NewDecoder(strings.NewReader(openapiDocument))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("opsapi: read the embedded OpenAPI document: %w", err)
	}
	server := basePath
	if server == "" {
		server = "/"
	}
	doc["servers"] = []any{map[string]any{"url": server}}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, fmt.Errorf("opsapi: write the OpenAPI document: %w", err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
