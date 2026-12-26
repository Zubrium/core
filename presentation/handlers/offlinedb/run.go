// Command core-offline performs an explicitly requested offline transfer.
// Endpoint JSON is read from environment variables to keep credentials out of argv.
package offlinedb

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Zubrium/core/v2/infrastructure/db/transfer"
)

func endpoint(env string) (transfer.OfflineEndpoint, error) {
	var e transfer.OfflineEndpoint
	if env == "" || os.Getenv(env) == "" {
		return e, errors.New("endpoint environment variable is required")
	}
	dec := json.NewDecoder(strings.NewReader(os.Getenv(env)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return e, errors.New("invalid endpoint configuration")
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return e, errors.New("invalid endpoint configuration")
	}
	return e, nil
}

func Run() {
	source := flag.String("source-env", "", "environment variable containing source endpoint JSON")
	destination := flag.String("destination-env", "", "environment variable containing destination endpoint JSON")
	mode := flag.String("mode", "", "plan or copy")
	offline := flag.Bool("confirm-offline", false, "confirm all writers are stopped and destination is isolated from runtimes")
	timeout := flag.Duration("timeout", 0, "explicit operation timeout")
	flag.Parse()
	if flag.NArg() != 0 || (*mode != "plan" && *mode != "copy") || !*offline || *timeout <= 0 {
		fail(errors.New("source-env, destination-env, mode, confirm-offline and positive timeout are required"))
	}
	s, err := endpoint(*source)
	if err != nil {
		fail(err)
	}
	d, err := endpoint(*destination)
	if err != nil {
		fail(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	report, err := transfer.TransferOffline(ctx, s, d, *mode == "plan", *offline)
	if err != nil {
		fail(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		fail(errors.New("write report failed"))
	}
}

// RunInit prepares a new destination without creating application records.
func RunInit() {
	destination := flag.String("destination-env", "", "environment variable containing destination endpoint JSON")
	atlas := flag.String("atlas", "", "pinned Atlas executable for server databases")
	timeout := flag.Duration("timeout", 0, "explicit operation timeout")
	busy := flag.Duration("sqlite-busy-timeout", 0, "explicit SQLite busy timeout")
	offline := flag.Bool("confirm-new-offline", false, "confirm destination is new and isolated")
	flag.Parse()
	if flag.NArg() != 0 || !*offline || *timeout <= 0 {
		fail(errors.New("destination-env, confirm-new-offline and positive timeout are required"))
	}
	e, err := endpoint(*destination)
	if err != nil {
		fail(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if err := transfer.InitializeOfflineDestination(ctx, e, *atlas, *timeout, *busy, *offline); err != nil {
		fail(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]string{"status": "initialized", "type": e.Type}); err != nil {
		fail(errors.New("write report failed"))
	}
}
func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
