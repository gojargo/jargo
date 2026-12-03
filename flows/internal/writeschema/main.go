// Command writeschema writes flow_config.schema.json next to the flows
// package, from flows.FlowConfigJSONSchema. Run it with go generate in the
// flows package; a test fails when the file drifts from the models.
package main

import (
	"fmt"
	"os"

	"github.com/gojargo/jargo/flows"
)

const schemaPath = "flow_config.schema.json"

func main() {
	schema, err := flows.FlowConfigJSONSchema()
	if err == nil {
		err = os.WriteFile(schemaPath, schema, 0o644) //nolint:gosec // a source file of the repository
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "writeschema:", err) //nolint:forbidigo // a command's error output
		os.Exit(1)                                   //nolint:forbidigo // a command's exit status
	}
}
