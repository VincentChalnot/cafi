// Command cafi-claimbench builds a synthetic content queue at the scale of a
// real instance and measures how long a worker takes to claim a blob.
//
// It only runs in a dedicated schema of the test database (DATABASE_URL must
// name the database PARADEDB_TEST_DB; the schema name starts with "claimbench"):
// never against an instance database. See docs/testing.md.
package main

import (
	"context"
	"fmt"
	"os"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "cafi-claimbench:", err)
		os.Exit(1)
	}
}
