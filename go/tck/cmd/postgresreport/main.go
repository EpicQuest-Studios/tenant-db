// Command postgresreport emits the normalized machine-readable Go postgres-3
// TCK report used for cross-language conformance comparison.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/EpicQuest-Studios/tenant-db/go/tck"
)

func main() {
	outputPath := flag.String("out", "", "write report to this file instead of stdout")
	flag.Parse()
	if flag.NArg() != 1 {
		fmt.Fprintf(os.Stderr, "usage: %s [-out report.json] <postgres-vector-directory>\n", os.Args[0])
		os.Exit(64)
	}
	if err := run(flag.Arg(0), *outputPath); err != nil {
		fmt.Fprintf(os.Stderr, "postgresreport: %v\n", err)
		os.Exit(1)
	}
}

func run(vectorDir, outputPath string) (err error) {
	databaseURL := os.Getenv("TENANTDB_PG_URL")
	if databaseURL == "" {
		return errors.New("TENANTDB_PG_URL is required")
	}
	report, err := tck.RunPostgresVectors(context.Background(), vectorDir, databaseURL)
	if err != nil {
		return err
	}
	var out io.Writer = os.Stdout
	var file *os.File
	if outputPath != "" {
		file, err = os.Create(outputPath)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := file.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}()
		out = file
	}
	if err := tck.WriteReportJSON(out, report); err != nil {
		return err
	}
	if report.Failed != 0 {
		return errors.New("postgres-3 conformance report contains failures")
	}
	return nil
}
