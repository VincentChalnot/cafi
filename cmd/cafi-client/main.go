package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	ignore "github.com/sabhiram/go-gitignore"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/scanner"
	"github.com/VincentChalnot/cafi/internal/transfer"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	_ "github.com/mattn/go-sqlite3"
)

// xdgDataDir returns the XDG data directory for cafi.
func xdgDataDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "cafi")
}

// xdgConfigDir returns the XDG config directory for cafi.
func xdgConfigDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "cafi")
}

// clientDBPath returns the path to the client SQLite database.
func clientDBPath() string {
	if v := os.Getenv("CAFI_DB_URL"); v != "" {
		return v
	}
	return filepath.Join(xdgDataDir(), "cafi.db")
}

// ignoreFilePath returns the path to the blocklist file. CAFI_IGNORE_FILE
// overrides the XDG location (containers have no meaningful home directory).
func ignoreFilePath() string {
	if v := os.Getenv("CAFI_IGNORE_FILE"); v != "" {
		return v
	}
	return filepath.Join(xdgConfigDir(), "ignore.txt")
}

// openClientDB opens the client SQLite database and creates tables if needed.
func openClientDB() (*sql.DB, error) {
	dbPath := clientDBPath()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("creating data directory: %w", err)
	}
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("opening client db: %w", err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS config (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL
	)`); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating config table: %w", err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS sources (
		source_code TEXT PRIMARY KEY,
		path TEXT NOT NULL
	)`); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating sources table: %w", err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS scan_state (
		source_id TEXT NOT NULL DEFAULT '',
		path TEXT NOT NULL,
		blake3 TEXT,
		mtime INTEGER,
		size INTEGER,
		sent_at INTEGER,
		PRIMARY KEY (source_id, path)
	)`); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating scan_state table: %w", err)
	}
	return db, nil
}

func getConfig(db *sql.DB, key string) (string, error) {
	var value string
	err := db.QueryRow(`SELECT value FROM config WHERE key = ?`, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return value, err
}

func setConfig(db *sql.DB, key, value string) error {
	_, err := db.Exec(`INSERT INTO config (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = ?`,
		key, value, value)
	return err
}

func promptInput(prompt string) string {
	fmt.Print(prompt)
	reader := bufio.NewReader(os.Stdin)
	text, _ := reader.ReadString('\n')
	return strings.TrimSpace(text)
}

// resolveServerAddr parses the server address supplied to "connect". A
// grpcs:// scheme requests TLS; grpc:// is accepted as plaintext. It returns
// the dialable address and whether TLS was requested (foundations §9).
func resolveServerAddr(addr string, tlsFlag bool) (dialAddr string, useTLS bool) {
	useTLS = tlsFlag
	switch {
	case strings.HasPrefix(addr, "grpcs://"):
		useTLS = true
		addr = strings.TrimPrefix(addr, "grpcs://")
	case strings.HasPrefix(addr, "grpc://"):
		addr = strings.TrimPrefix(addr, "grpc://")
	}
	return addr, useTLS
}

// transportCredentials returns TLS credentials (system roots) when useTLS is
// true, otherwise insecure credentials. The server itself speaks plaintext;
// TLS is terminated by a reverse proxy in front of it (foundations §9).
func transportCredentials(useTLS bool) grpc.DialOption {
	if useTLS {
		return grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	return grpc.WithTransportCredentials(insecure.NewCredentials())
}

func main() {
	rootCmd := &cobra.Command{
		Use:   "cafi-client",
		Short: "Cafi content-addressable file indexer client",
	}

	rootCmd.AddCommand(connectCmd())
	rootCmd.AddCommand(sourceCmd())
	rootCmd.AddCommand(scanCmd())
	rootCmd.AddCommand(daemonCmd())
	rootCmd.AddCommand(searchCmd())

	if err := rootCmd.Execute(); err != nil {
		var exit *exitError
		if errors.As(err, &exit) {
			os.Exit(exit.code)
		}
		os.Exit(1)
	}
}

func connectCmd() *cobra.Command {
	var token string
	var noRemoteCheck bool
	var useTLSFlag bool

	cmd := &cobra.Command{
		Use:     "connect <server>",
		Aliases: []string{"add", "new"},
		Short:   "Configure the server connection",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			// Resolve the server address: grpcs:// requests TLS, grpc:// is
			// plaintext, and --tls forces TLS for a bare host:port (foundations §9).
			dialAddr, useTLS := resolveServerAddr(args[0], useTLSFlag)

			// Check existing config
			existing, _ := getConfig(db, "server")
			if existing != "" {
				fmt.Printf("Warning: existing connection to %q will be overwritten.\n", existing)
				answer := promptInput("Continue? [y/N] ")
				if !strings.EqualFold(answer, "y") && !strings.EqualFold(answer, "yes") {
					fmt.Println("Aborted.")
					return nil
				}
			}

			if token == "" {
				token = promptInput("Token: ")
				if token == "" {
					return fmt.Errorf("token is required")
				}
			}

			// Verify connectivity unless skipped
			skipVerify := noRemoteCheck || os.Getenv("CAFI_SKIP_VERIFY") == "1"
			if !skipVerify {
				fmt.Printf("Verifying connectivity to %s...\n", dialAddr)
				conn, err := grpc.NewClient(dialAddr, transportCredentials(useTLS))
				if err != nil {
					return fmt.Errorf("failed to connect to server: %w", err)
				}
				defer conn.Close()

				client := cafiv1.NewIndexerClient(conn)
				// Attach token in Authorization metadata and call Ping
				md := metadata.Pairs("authorization", "Bearer "+token)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				ctx = metadata.NewOutgoingContext(ctx, md)
				if _, err := client.Ping(ctx, &cafiv1.PingRequest{}); err != nil {
					return fmt.Errorf("server ping failed: %w", err)
				}
				fmt.Println("Connection and token verified.")
			}

			if err := setConfig(db, "server", dialAddr); err != nil {
				return fmt.Errorf("saving server config: %w", err)
			}
			if err := setConfig(db, "token", token); err != nil {
				return fmt.Errorf("saving token config: %w", err)
			}
			if err := setConfig(db, "tls", strconv.FormatBool(useTLS)); err != nil {
				return fmt.Errorf("saving tls config: %w", err)
			}
			fmt.Printf("Connected to %s (TLS: %v)\n", dialAddr, useTLS)
			return nil
		},
	}
	cmd.Flags().StringVar(&token, "token", "", "Authentication token")
	cmd.Flags().BoolVar(&noRemoteCheck, "no-remote-check", false, "Skip server connectivity check")
	cmd.Flags().BoolVar(&useTLSFlag, "tls", false, "Connect to the server over TLS (grpcs:// also enables this)")
	return cmd
}

func sourceCmd() *cobra.Command {
	sourceCmd := &cobra.Command{
		Use:   "source",
		Short: "Manage local sources",
	}

	sourceCmd.AddCommand(sourceAddCmd())
	sourceCmd.AddCommand(sourceRemoveCmd())
	sourceCmd.AddCommand(sourceListCmd())
	sourceCmd.AddCommand(sourceRefreshTokenCmd())
	sourceCmd.AddCommand(sourceUpdatePathCmd())

	return sourceCmd
}

func sourceAddCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "add <source_code> <localpath>",
		Aliases: []string{"create", "new"},
		Short:   "Add a local source",
		Args:    cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			// Check if source already exists
			var exists string
			err = db.QueryRow(`SELECT source_code FROM sources WHERE source_code = ?`, args[0]).Scan(&exists)
			if err == nil {
				return fmt.Errorf("source %q already exists", args[0])
			}

			absPath, err := filepath.Abs(args[1])
			if err != nil {
				return fmt.Errorf("resolving path: %w", err)
			}

			_, err = db.Exec(`INSERT INTO sources (source_code, path) VALUES (?, ?)`, args[0], absPath)
			if err != nil {
				return fmt.Errorf("adding source: %w", err)
			}
			fmt.Printf("Source %q added (path: %s)\n", args[0], absPath)
			return nil
		},
	}
}

func sourceRemoveCmd() *cobra.Command {
	var purgeRemote bool
	cmd := &cobra.Command{
		Use:     "remove <source_code>",
		Aliases: []string{"rm", "delete"},
		Short:   "Remove a local source",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			sourceCode := args[0]

			if purgeRemote {
				serverAddr, _ := getConfig(db, "server")
				token, _ := getConfig(db, "token")
				if serverAddr == "" || token == "" {
					return fmt.Errorf("server connection required for --purge-remote; run 'cafi-client connect --help'")
				}
				fmt.Printf("Purging remote data for source %q...\n", sourceCode)
				// Connect and send purge (via a sync stream with special handling)
				// For now, just log - full purge would need a dedicated RPC
				fmt.Printf("Warning: remote purge via gRPC not yet implemented (requires dedicated RPC)\n")
			}

			// Delete scan_state entries for this source
			_, err = db.Exec(`DELETE FROM scan_state WHERE source_id = ?`, sourceCode)
			if err != nil {
				return fmt.Errorf("deleting scan state: %w", err)
			}

			// Delete the source
			ct, err := db.Exec(`DELETE FROM sources WHERE source_code = ?`, sourceCode)
			if err != nil {
				return fmt.Errorf("removing source: %w", err)
			}
			rows, _ := ct.RowsAffected()
			if rows == 0 {
				return fmt.Errorf("source %q not found", sourceCode)
			}
			fmt.Printf("Source %q removed\n", sourceCode)
			return nil
		},
	}
	cmd.Flags().BoolVar(&purgeRemote, "purge-remote", false, "Also purge remote data for this source")
	return cmd
}

func sourceListCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "List all local sources",
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			rows, err := db.Query(`SELECT source_code, path FROM sources`)
			if err != nil {
				return fmt.Errorf("querying sources: %w", err)
			}
			defer rows.Close()

			fmt.Printf("%-20s %-40s\n", "CODE", "PATH")
			fmt.Printf("%-20s %-40s\n", "----", "----")
			for rows.Next() {
				var code, path string
				if err := rows.Scan(&code, &path); err != nil {
					return fmt.Errorf("scanning source: %w", err)
				}
				fmt.Printf("%-20s %-40s\n", code, path)
			}
			return nil
		},
	}
}

func sourceRefreshTokenCmd() *cobra.Command {
	var token string

	cmd := &cobra.Command{
		Use:   "refresh-token",
		Short: "Update the stored authentication token",
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			if token == "" {
				token = promptInput("New token: ")
				if token == "" {
					return fmt.Errorf("token is required")
				}
			}

			if err := setConfig(db, "token", token); err != nil {
				return fmt.Errorf("saving token: %w", err)
			}
			fmt.Println("Token updated.")
			return nil
		},
	}
	cmd.Flags().StringVar(&token, "token", "", "New authentication token")
	return cmd
}

func sourceUpdatePathCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "update-path <source_code> <localpath>",
		Short: "Update the local path of a source",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			db, err := openClientDB()
			if err != nil {
				return err
			}
			defer db.Close()

			absPath, err := filepath.Abs(args[1])
			if err != nil {
				return fmt.Errorf("resolving path: %w", err)
			}

			ct, err := db.Exec(`UPDATE sources SET path = ? WHERE source_code = ?`, absPath, args[0])
			if err != nil {
				return fmt.Errorf("updating source path: %w", err)
			}
			rows, _ := ct.RowsAffected()
			if rows == 0 {
				return fmt.Errorf("source %q not found", args[0])
			}
			fmt.Printf("Source %q path updated to %s\n", args[0], absPath)
			return nil
		},
	}
}

type sourceEntry struct {
	Code string
	Path string
}

func scanCmd() *cobra.Command {
	var opts scanOptions
	var scheduleSpec string
	var runNow bool
	var retry time.Duration

	cmd := &cobra.Command{
		Use:   "scan",
		Short: "Scan all configured sources and sync to the server (once, or on a schedule)",
		Long: `Scan all configured sources and sync what changed to the server.

Only files whose size or mtime moved are read again; the server then puts the
folders that changed, and their ancestors, back in the classification queue.

--source CODE scans one source only. --only PREFIX[,PREFIX...] goes further: it walks
only those sub-trees of the source (paths relative to its root, "Documents" or
"Photos/2023") and only considers deletions inside them. The state of every other
file is left exactly as it is and nothing is sent for it, so a narrower scan can
follow a wider one without reporting the rest of the source as deleted. Inside the
scope the usual rules hold: a file that is gone, or that the ignore file now
excludes, is reported deleted, and a prefix that is empty or missing while files
are indexed under it is refused unless --allow-empty is given.

With --schedule the command keeps running and rescans on its own: "03:00" every
night at that local time, "6h" every six hours. A failed scan is tried again
after --retry. Run it under systemd, or a container with a restart policy.

SIGINT and SIGTERM stop a scan cleanly: hashing stops, the events already sent are
acknowledged and the scan state is saved (a second signal quits at once). The exit
status is 130 or 143, and the next scan carries on where this one stopped.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop, caught := scanContext(cmd.Context())
			defer stop()
			if scheduleSpec == "" {
				return interruptedExit(cmd, runScan(ctx, opts), caught)
			}
			next, err := parseSchedule(scheduleSpec)
			if err != nil {
				return err
			}
			if opts.DryRun || opts.ResetState {
				return fmt.Errorf("--schedule cannot be combined with --dry-run or --reset-state")
			}
			return interruptedExit(cmd, runScheduled(ctx, next, runNow, retry, func() error {
				return runScan(ctx, opts)
			}, time.Now, sleepCtx), caught)
		},
	}
	cmd.Flags().StringVar(&scheduleSpec, "schedule", "", `Keep running and scan on a schedule: a time of day ("03:00", local) or an interval ("6h")`)
	cmd.Flags().BoolVar(&runNow, "run-now", false, "With --schedule: scan at startup too, not only at the next slot")
	cmd.Flags().DurationVar(&retry, "retry", 15*time.Minute, "With --schedule: wait this long before trying again after a failed scan")
	cmd.Flags().IntVar(&opts.Parallelism, "parallelism", 4, "Number of concurrent file readers (hashing); raise it on a network filesystem")
	cmd.Flags().BoolVar(&opts.DryRun, "dry-run", false, "Scan only, do not connect to server or modify state")
	cmd.Flags().BoolVar(&opts.ResetState, "reset-state", false, "Clear scan_state before scanning (only the --only sub-trees of the --source, when given)")
	cmd.Flags().BoolVarP(&opts.Verbose, "verbose", "v", false, "Display every path scanned")
	cmd.Flags().IntVar(&pullOptions.MaxConcurrent, "max-pulls", 2, "Transfers served at once when the server asks for file contents (remote sources); 0 never sends contents")
	cmd.Flags().Uint64Var(&pullOptions.MaxBlobSize, "max-blob-size", 0, "Never send files larger than this many bytes when the server asks for them (0 = no limit)")
	cmd.Flags().BoolVar(&opts.AllowEmpty, "allow-empty", false, "Accept a source (or --only prefix) that is now empty although files were indexed (otherwise it is refused: the volume is probably not mounted)")
	cmd.Flags().StringVar(&opts.Source, "source", "", "Scan this source only (by code)")
	cmd.Flags().StringSliceVar(&opts.Only, "only", nil, "Walk only these sub-trees of the source, relative to its root (comma-separated or repeated); deletions are considered inside them only. Needs --source when several sources are configured")
	return cmd
}

// scanOptions are the settings of one scan.
type scanOptions struct {
	Parallelism int
	DryRun      bool
	ResetState  bool
	Verbose     bool
	AllowEmpty  bool
	// Source restricts the scan to one source, by code; Only to sub-trees of
	// it (prefixes relative to the root of the source).
	Source string
	Only   []string
}

// selectSources applies --source and --only to the configured sources: the
// sources to scan and the normalised prefixes (nil: whole sources).
func selectSources(all []sourceEntry, opts scanOptions) ([]sourceEntry, []string, error) {
	only, err := scanner.NormalizePrefixes(opts.Only)
	if err != nil {
		return nil, nil, fmt.Errorf("--only: %w", err)
	}
	sources := all
	if opts.Source != "" {
		sources = nil
		for _, s := range all {
			if s.Code == opts.Source {
				sources = append(sources, s)
			}
		}
		if len(sources) == 0 {
			return nil, nil, fmt.Errorf("no source %q is configured here; run 'cafi-client source list'", opts.Source)
		}
	}
	if len(only) > 0 && len(sources) != 1 {
		return nil, nil, fmt.Errorf("--only is relative to the root of one source: give --source CODE (%d sources are configured)", len(all))
	}
	return sources, only, nil
}

// errInterrupted ends a scan stopped by SIGINT or SIGTERM once its state is
// saved. The next scan carries on from there.
var errInterrupted = errors.New("scan interrupted: the events already sent and the scan state are saved; run the scan again to carry on")

// ackDrainTimeout is how long an interrupted scan waits for the server to
// acknowledge what it already sent.
var ackDrainTimeout = 5 * time.Second

// ackIdleTimeout is how long the server may stay silent, while the client waits
// for an ACK or the Stop, before the scan gives up. The server sends a
// Heartbeat during the work that sends nothing else, so silence is not slowness.
var ackIdleTimeout = 30 * time.Second

// exitError makes the process exit with a given status.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

// scanContext is cancelled by the first SIGINT or SIGTERM; a second one quits
// at once. caught tells which signal came first.
func scanContext(parent context.Context) (ctx context.Context, stop func(), caught func() os.Signal) {
	ctx, cancel := context.WithCancel(parent)
	ch := make(chan os.Signal, 2)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	var mu sync.Mutex
	var first os.Signal
	go func() {
		select {
		case sig := <-ch:
			mu.Lock()
			first = sig
			mu.Unlock()
			log.Printf("Received %s: stopping and saving the scan state (send it again to quit at once)", sig)
			cancel()
		case <-done:
			return
		}
		select {
		case sig := <-ch:
			os.Exit(signalExitCode(sig))
		case <-done:
		}
	}()
	stop = func() {
		signal.Stop(ch)
		close(done)
		cancel()
	}
	caught = func() os.Signal {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
	return ctx, stop, caught
}

func signalExitCode(sig os.Signal) int {
	if sig == syscall.SIGTERM {
		return 143
	}
	return 130
}

// interruptedExit turns errInterrupted into the conventional exit status of
// the signal that caused it.
func interruptedExit(cmd *cobra.Command, err error, caught func() os.Signal) error {
	if errors.Is(err, errInterrupted) {
		cmd.SilenceUsage = true
		return &exitError{code: signalExitCode(caught()), err: err}
	}
	return err
}

func searchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "search",
		Short: "Search indexed files (not yet implemented)",
		RunE: func(cmd *cobra.Command, args []string) error {
			fmt.Println("Search is not yet implemented in this version.")
			return nil
		},
	}
	return cmd
}

func runScan(ctx context.Context, opts scanOptions) error {
	parallelism, dryRun, verbose, allowEmpty := opts.Parallelism, opts.DryRun, opts.Verbose, opts.AllowEmpty
	if ctx.Err() != nil {
		return errInterrupted
	}
	if parallelism <= 0 {
		return errors.New("--parallelism must be positive")
	}
	if pullOptions.MaxConcurrent < 0 {
		return errors.New("--max-pulls must not be negative (0 never sends contents)")
	}
	if dryRun && opts.ResetState {
		return errors.New("--dry-run cannot be combined with --reset-state")
	}
	clientDB, err := openClientDB()
	if err != nil {
		return err
	}
	defer clientDB.Close()

	// Read config
	serverAddr, _ := getConfig(clientDB, "server")
	token, _ := getConfig(clientDB, "token")
	tlsStr, _ := getConfig(clientDB, "tls")
	useTLS := tlsStr == "true"

	if serverAddr == "" || token == "" {
		return fmt.Errorf("server connection not configured; run 'cafi-client connect --help'")
	}

	// Read sources
	rows, err := clientDB.Query(`SELECT source_code, path FROM sources`)
	if err != nil {
		return fmt.Errorf("reading sources: %w", err)
	}
	var sources []sourceEntry
	for rows.Next() {
		var s sourceEntry
		if err := rows.Scan(&s.Code, &s.Path); err != nil {
			rows.Close()
			return fmt.Errorf("scanning source row: %w", err)
		}
		sources = append(sources, s)
	}
	rows.Close()

	if len(sources) == 0 {
		return fmt.Errorf("no sources configured; run 'cafi-client source --help'")
	}

	sources, only, err := selectSources(sources, opts)
	if err != nil {
		return err
	}

	// Load blocklist
	var gitIgnore *ignore.GitIgnore
	ignPath := ignoreFilePath()
	if _, err := os.Stat(ignPath); err == nil {
		gitIgnore, err = ignore.CompileIgnoreFile(ignPath)
		if err != nil {
			return fmt.Errorf("loading blocklist from %s: %w", ignPath, err)
		}
	}

	// Open state DB (using scanner package)
	stateDBPath := clientDBPath()
	stateDB, err := scanner.OpenStateDB(stateDBPath)
	if err != nil {
		return fmt.Errorf("opening state db: %w", err)
	}
	defer stateDB.Close()

	// Reset state if requested: all of it, or the scope of the scan.
	if opts.ResetState {
		var err error
		if opts.Source == "" && len(only) == 0 {
			err = stateDB.DeleteAll()
		} else {
			err = stateDB.DeleteScope(sources[0].Code, only)
		}
		if err != nil {
			return fmt.Errorf("clearing scan_state: %w", err)
		}
	}

	var failed []string // sources left untouched because they could not be scanned safely
	var unreadable unreadableTotals
	start := time.Now()

	if !dryRun {
		// Test connection to server
		fmt.Printf("Testing connection to %s...\n", serverAddr)
		conn, err := grpc.NewClient(serverAddr, transportCredentials(useTLS))
		if err != nil {
			return fmt.Errorf("connecting to server: %w", err)
		}

		defer conn.Close()
		md := metadata.Pairs("authorization", "Bearer "+token)
		streamCtx, cancelStream := context.WithCancel(metadata.NewOutgoingContext(context.Background(), md))
		defer cancelStream()
		// A blocked Send must also observe the deadline for draining on interruption.
		drainTimeout := ackDrainTimeout
		drain := context.AfterFunc(ctx, func() {
			select {
			case <-time.After(drainTimeout):
				cancelStream()
			case <-streamCtx.Done():
			}
		})
		defer drain()

		client := cafiv1.NewIndexerClient(conn)
		stream, err := client.Sync(streamCtx)
		if err != nil {
			return fmt.Errorf("opening sync stream: %w", err)
		}

		// Send handshake with first source
		var codes []string
		for _, src := range sources {
			codes = append(codes, src.Code)
		}
		hs := &cafiv1.Handshake{ClientVersion: "v1.0.0", SourceCode: sources[0].Code, SourceCodes: codes}
		if pullOptions.MaxConcurrent > 0 {
			hs.Capabilities = []string{"content-pull", transfer.Capability}
			hs.MaxConcurrentPulls = uint32(pullOptions.MaxConcurrent)
			hs.MaxBlobSize = pullOptions.MaxBlobSize
		}
		handshake := &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: hs}}
		if err := stream.Send(handshake); err != nil {
			return fmt.Errorf("sending handshake: %w", err)
		}
		if verbose {
			log.Printf("Sent: %v", handshake)
		}

		// Process all sources
		var totalFiles, totalCandidates, totalDeleted int
		var acked int
		var recvErr error
		recvDone := make(chan struct{})
		var ending atomic.Bool
		var pending sync.Map // [source, path] -> digest (empty for delete); one event per path per stream
		scanCtx, stopScan := context.WithCancel(ctx)
		defer stopScan()
		// State writes are batched: one transaction per many files instead of
		// one fsync per file.
		writer := stateDB.NewWriter(scanner.DefaultBatchOps, scanner.DefaultBatchWindow)
		defer writer.Close()
		// gRPC streams do not support concurrent Send: serialise the senders.
		var sendMu sync.Mutex
		send := func(m *cafiv1.ClientMessage) error {
			sendMu.Lock()
			defer sendMu.Unlock()
			return stream.Send(m)
		}

		// Serves the server's PullRequests (content of remote sources), after the
		// scan: the server asks once it has our EndOfQueue.
		pulls := newPullServer(sources, send, pullOptions.MaxConcurrent, pullOptions.MaxBlobSize, verbose)
		// Any traffic, in either direction, counts as activity: a long transfer
		// must not look like a dead server.
		var lastActivity atomic.Int64
		lastActivity.Store(time.Now().UnixNano())
		touch := func() { lastActivity.Store(time.Now().UnixNano()) }
		// A server that stops answering must also free a Send blocked on flow
		// control, not only the wait after the end of the queue: a watchdog
		// cancels the stream when events or the Stop are owed and nothing came.
		var outstanding atomic.Int64
		var timedOut atomic.Bool
		go func() {
			tick := time.NewTicker(max(time.Millisecond, min(time.Second, ackIdleTimeout/4)))
			defer tick.Stop()
			for {
				select {
				case <-streamCtx.Done():
					return
				case <-tick.C:
					if (outstanding.Load() > 0 || ending.Load()) && time.Since(time.Unix(0, lastActivity.Load())) > ackIdleTimeout {
						timedOut.Store(true)
						cancelStream()
						return
					}
				}
			}
		}()
		sendRaw := send
		send = func(m *cafiv1.ClientMessage) error { touch(); return sendRaw(m) }
		pulls.send = send

		// Join the only producer of pull goroutines and ACK writes first. On
		// every exit, including idle timeout, writer.Close runs after both.
		defer func() {
			cancelStream()
			<-recvDone
			pulls.cancelAll()
			pulls.wait()
		}()
		go func() {
			defer close(recvDone)
			defer stopScan()
			defer cancelStream()
			for {
				resp, err := stream.Recv()
				if err != nil {
					recvErr = fmt.Errorf("sync ended before Stop: %w", err)
					return
				}
				touch()
				if verbose {
					log.Printf("Received: %v", resp)
				}
				switch msg := resp.Message.(type) {
				case *cafiv1.ServerMessage_EventAck:
					a := msg.EventAck
					code, path := a.GetSourceCode(), a.GetPath()
					digest, exists := pending.LoadAndDelete([2]string{code, path})
					if !exists || digest != a.GetBlake3() {
						recvErr = errors.New("unexpected event acknowledgement")
						return
					}
					outstanding.Add(-1)
					if digest == "" {
						writer.Delete(code, path)
					} else {
						writer.MarkSent(code, path)
					}
					acked++
				case *cafiv1.ServerMessage_SyncError:
					recvErr = errors.New("server rejected a sync event")
					return
				case *cafiv1.ServerMessage_PullRequest:
					pulls.handle(msg.PullRequest)
				case *cafiv1.ServerMessage_CancelPull:
					pulls.cancel(msg.CancelPull.GetRequestId())
				case *cafiv1.ServerMessage_ReadRange:
					pulls.readRange(msg.ReadRange)
				case *cafiv1.ServerMessage_CloseTransfer:
					pulls.cancel(msg.CloseTransfer.GetRequestId())
				case *cafiv1.ServerMessage_Heartbeat:
					// Activity, already counted above.
				case *cafiv1.ServerMessage_Stop:
					if verbose {
						log.Printf("Received Stop from server")
					}
					if !ending.Load() {
						recvErr = errors.New("server stopped before end of queue")
					}
					return
				}
			}
		}()

		var sendErr error
		sendEvent := func(fe *cafiv1.FileEvent) {
			pending.Store([2]string{fe.GetSourceCode(), fe.GetPath()}, fe.GetBlake3())
			outstanding.Add(1)
			m := &cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_FileEvent{FileEvent: fe}}
			if err := send(m); err != nil {
				sendErr = fmt.Errorf("sending sync event: %w", err)
				stopScan()
			} else if verbose {
				log.Printf("Sent: %v", m)
			}
		}
		for _, src := range sources {
			if scanCtx.Err() != nil {
				break
			}
			fmt.Printf("\nScanning source %q...\n", src.Code)
			if verbose {
				log.Printf("Root: %s%s", src.Path, scopeNote(only))
			}

			// The planner reads the state: make sure our own writes are in.
			if err := writer.Flush(); err != nil {
				return err
			}
			plan, err := planSource(scanCtx, src, gitIgnore, stateDB, only, verbose, allowEmpty)
			if scanCtx.Err() != nil {
				break
			}
			var skipped *skipError
			if errors.As(err, &skipped) {
				log.Print(skipped)
				failed = append(failed, src.Code)
				continue
			} else if err != nil {
				return err
			}
			totalFiles += plan.files
			totalCandidates += len(plan.candidates)
			deleted := plan.deleted

			// Hash with `parallelism` concurrent readers; each file is persisted in the
			// scan state (batched) and its event sent as soon as it is hashed, so an
			// interrupted scan loses at most the files still in flight and a long
			// scan makes visible progress on the server.
			hashCandidates(scanCtx, src, plan, parallelism, verbose, func(c scanner.Candidate) {
				writer.Upsert(src.Code, c.Path, c.Blake3, c.Mtime, c.Size)
				sendEvent(&cafiv1.FileEvent{
					Blake3: c.Blake3, Path: c.Path, Mtime: c.Mtime, Size: c.Size, MimeType: c.MimeType,
					EventType: cafiv1.EventType_EVENT_TYPE_UPSERT, SourceCode: src.Code,
				})
			})
			totalCandidates -= len(plan.unreadableFiles)
			unreadable.add(plan)
			if scanCtx.Err() != nil || len(deleted) == 0 {
				continue
			}
			for _, p := range deleted {
				writer.PendingDelete(src.Code, p)
			}
			if err := writer.Flush(); err != nil {
				return err
			}
			for _, p := range deleted {
				if scanCtx.Err() != nil {
					break
				}
				sendEvent(&cafiv1.FileEvent{Path: p, EventType: cafiv1.EventType_EVENT_TYPE_DELETED, SourceCode: src.Code})
				totalDeleted++
			}
		}

		if scanCtx.Err() == nil {
			ending.Store(true)
			if err := send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_EndOfQueue{EndOfQueue: &cafiv1.EndOfQueue{}}}); err != nil {
				if ctx.Err() != nil {
					return errInterrupted
				}
				return fmt.Errorf("sending end of queue: %w", err)
			}
			select {
			case <-recvDone:
			case <-ctx.Done():
			}
		}
		if ctx.Err() != nil {
			// Half-close only while scanning (pulls may send after EndOfQueue).
			// The cancellation deadline above bounds the ACK drain in either case.
			if !ending.Load() {
				sendMu.Lock()
				_ = stream.CloseSend()
				sendMu.Unlock()
			} else {
				cancelStream()
			}
			<-recvDone
			return errInterrupted
		}
		if timedOut.Load() {
			<-recvDone
			return fmt.Errorf("timeout waiting for the server: %d events unacknowledged, nothing received for %s", outstanding.Load(), ackIdleTimeout)
		}
		if sendErr != nil {
			return sendErr
		}
		<-recvDone
		if recvErr != nil {
			return recvErr
		}
		if acked != totalCandidates+totalDeleted {
			return fmt.Errorf("incomplete sync: %d of %d events acknowledged", acked, totalCandidates+totalDeleted)
		}

		if err := writer.Flush(); err != nil {
			return err
		}

		fmt.Printf("\n=== Scan Summary ===\n")
		fmt.Printf("Total files:  %d\n", totalFiles)
		fmt.Printf("Candidates:   %d\n", totalCandidates)
		fmt.Printf("Deleted:      %d\n", totalDeleted)
		fmt.Printf("ACKed:        %d / %d\n", acked, totalCandidates+totalDeleted)
		unreadable.print()
		fmt.Printf("Duration:     %.1fs\n", time.Since(start).Seconds())
		if len(failed) > 0 {
			return fmt.Errorf("%d source(s) could not be scanned and were left untouched: %s", len(failed), strings.Join(failed, ", "))
		}
	} else {
		// Dry run mode
		for _, src := range sources {
			fmt.Printf("\nScanning source %q (%s)%s...\n", src.Code, src.Path, scopeNote(only))

			plan, err := planSource(ctx, src, gitIgnore, stateDB, only, verbose, allowEmpty)
			if ctx.Err() != nil {
				return errInterrupted
			}
			var skipped *skipError
			if errors.As(err, &skipped) {
				log.Print(skipped)
				failed = append(failed, src.Code)
				continue
			} else if err != nil {
				return err
			}
			var hashed []scanner.Candidate
			hashCandidates(ctx, src, plan, parallelism, verbose, func(c scanner.Candidate) { hashed = append(hashed, c) })
			if ctx.Err() != nil {
				return errInterrupted
			}
			sort.Slice(hashed, func(i, j int) bool { return hashed[i].Path < hashed[j].Path })
			unreadable.add(plan)

			fmt.Println("--- DRY RUN ---")
			for _, c := range hashed {
				fmt.Printf("  UPSERT %s:/%s (blake3=%s, mime=%s, size=%d)\n",
					src.Code, c.Path, c.Blake3, c.MimeType, c.Size)
			}
			for _, p := range plan.deleted {
				fmt.Printf("  DELETED %s:/%s\n", src.Code, p)
			}
		}
		fmt.Printf("\n")
		unreadable.print()
		fmt.Printf("Duration: %.1fs\n", time.Since(start).Seconds())
		if len(failed) > 0 {
			return fmt.Errorf("%d source(s) could not be scanned: %s", len(failed), strings.Join(failed, ", "))
		}
	}
	return nil
}

// skipError means a source was left untouched on purpose; the scan goes on
// with the other sources and exits non-zero.
type skipError struct{ msg string }

func (e *skipError) Error() string { return e.msg }

// sourcePlan is what the scan of one source decided to do.
type sourcePlan struct {
	files      int
	candidates []scanner.Candidate
	deleted    []string
	// unreadableDirs are directories (or entries) that could not be listed or
	// stat'ed; unreadableFiles could not be hashed. Neither is touched.
	unreadableDirs  []scanner.Unreadable
	unreadableFiles []scanner.Unreadable
	// shielded is the number of indexed files below unreadable directories:
	// kept as they are instead of being reported deleted.
	shielded int
}

// planSource walks a source, compares it with the scan state and hashes what
// changed. Whatever it could not read is neither sent nor deleted: the state
// of an unreadable sub-directory is left exactly as it was, and an unreadable
// file keeps its previous state so the next scan tries again. Only aggregates
// are logged; paths are printed in verbose mode.
//
// With only (see scanner.NormalizePrefixes) the walk and the comparison are
// restricted to those sub-trees: the state outside them is not even read into
// the comparison, so nothing outside can be reported deleted.
func planSource(ctx context.Context, src sourceEntry, gitIgnore *ignore.GitIgnore, stateDB *scanner.StateDB, only []string, verbose, allowEmpty bool) (*sourcePlan, error) {
	walk, err := scanner.Walk(ctx, src.Code, src.Path, gitIgnore, verbose, only)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &skipError{fmt.Sprintf("source %q: %v", src.Code, err)}
	}
	fmt.Printf("  Found %d files\n", len(walk.Files))

	stateEntries, err := stateDB.GetAll(src.Code)
	if err != nil {
		return nil, fmt.Errorf("reading state for %s: %w", src.Code, err)
	}

	candidates, deleted := scanner.DetectChanges(walk.Files, scanner.ScopeState(stateEntries, only))
	deleted, shielded := scanner.FilterDeleted(deleted, walk.Unreadable)
	if len(only) == 0 {
		if err := guardEmptyScan(src.Code, len(walk.Files), len(deleted), allowEmpty); err != nil {
			return nil, &skipError{err.Error()}
		}
	} else if err := guardEmptyScope(src.Code, scanner.EmptiedPrefixes(only, walk.Files, deleted), allowEmpty); err != nil {
		return nil, &skipError{err.Error()}
	}
	if verbose {
		for _, u := range walk.Unreadable {
			log.Printf("unreadable %s:/%s: %s", src.Code, u.Path, u.Code)
		}
	}
	return &sourcePlan{
		files:          len(walk.Files),
		candidates:     candidates,
		deleted:        deleted,
		unreadableDirs: walk.Unreadable,
		shielded:       shielded,
	}, nil
}

// progressInterval is how often a long hashing phase logs its aggregate
// progress line.
const progressInterval = 30 * time.Second

// hashCandidates hashes the candidates of a plan with `workers` concurrent
// readers and hands each processed candidate to emit as soon as it is ready
// (see scanner.ProcessCandidatesStream). The files that could not be read are
// recorded in the plan, and logged as counts (paths only with -v). While it
// runs, an aggregate progress line is printed every progressInterval.
func hashCandidates(ctx context.Context, src sourceEntry, plan *sourcePlan, workers int, verbose bool, emit func(scanner.Candidate)) {
	if len(plan.candidates) == 0 {
		return
	}
	progress := scanner.NewProgress(plan.candidates)
	fmt.Printf("  Hashing %d files (%.1f GB) with %d workers\n", progress.Total, float64(progress.TotalBytes)/1e9, workers)
	done := make(chan struct{})
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		t := time.NewTicker(progressInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				fmt.Println("  " + progress.Line())
			case <-done:
				return
			}
		}
	}()
	plan.unreadableFiles = scanner.ProcessCandidatesStream(ctx, src.Path, plan.candidates, workers, progress, emit)
	close(done)
	<-reported
	fmt.Println("  " + progress.Line())
	if verbose {
		for _, u := range plan.unreadableFiles {
			log.Printf("unreadable file %s:/%s: %s", src.Code, u.Path, u.Code)
		}
	}
}

// unreadableTotals aggregates what could not be read across sources.
type unreadableTotals struct {
	dirs, files []scanner.Unreadable
	shielded    int
}

func (t *unreadableTotals) add(p *sourcePlan) {
	t.dirs = append(t.dirs, p.unreadableDirs...)
	t.files = append(t.files, p.unreadableFiles...)
	t.shielded += p.shielded
}

// print reports aggregates only (counts per error code, never paths).
func (t *unreadableTotals) print() {
	if len(t.dirs) > 0 {
		fmt.Printf("Unreadable:   %d directories/entries (%s); %d indexed files below them left untouched\n",
			len(t.dirs), scanner.SummarizeCodes(t.dirs), t.shielded)
	}
	if len(t.files) > 0 {
		fmt.Printf("Unreadable:   %d files (%s); left untouched, retried by the next scan\n",
			len(t.files), scanner.SummarizeCodes(t.files))
	}
}

// guardEmptyScan refuses to treat a source as entirely deleted. A source that
// walks to zero files while the scan would delete some indexed ones is almost
// always a volume that is not mounted (or mounted at the wrong path), not a
// user who deleted everything: acting on it would tell the server that every
// file is gone and make the next scan rehash them all. (Files below
// unreadable directories are not counted: they are never deleted.)
func guardEmptyScan(code string, files, wouldDelete int, allowEmpty bool) error {
	if files == 0 && wouldDelete > 0 && !allowEmpty {
		return fmt.Errorf("source %q is empty but %d files are indexed: is its volume mounted at the registered path? refusing to mark them deleted (use --allow-empty to override)", code, wouldDelete)
	}
	return nil
}

// guardEmptyScope is the empty-source guard of a scoped scan, per prefix: a
// sub-tree that walks to no file while files are indexed under it is almost
// always one that is not mounted, not there, or that the ignore file now
// excludes as a whole, not one the user emptied.
func guardEmptyScope(code string, emptied []scanner.EmptiedPrefix, allowEmpty bool) error {
	if len(emptied) == 0 || allowEmpty {
		return nil
	}
	var parts []string
	for _, e := range emptied {
		parts = append(parts, fmt.Sprintf("%q (%d files indexed)", e.Prefix, e.Deleted))
	}
	return fmt.Errorf("source %q: nothing found under %s: is the volume mounted at the registered path, and is the prefix right? refusing to mark those files deleted (use --allow-empty to override)", code, strings.Join(parts, ", "))
}

// scopeNote names the scope of a scan in its output, "" for a whole source.
func scopeNote(only []string) string {
	if len(only) == 0 {
		return ""
	}
	return " only " + strings.Join(only, ", ")
}
