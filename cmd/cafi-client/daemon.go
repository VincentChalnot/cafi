package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
	"github.com/VincentChalnot/cafi/internal/transfer"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// downloadOptions are set from the daemon flags.
var downloadOptions = struct {
	// MaxConcurrent is the downloads served at once; 0 = the daemon does not
	// attach, and no original ever leaves this machine through it.
	MaxConcurrent int
	// MaxFileSize refuses files larger than this many bytes; 0 = no limit.
	MaxFileSize uint64
}{MaxConcurrent: 2}

// The application heartbeat proves the client loop is alive, not only its TCP
// connection. Variables so tests need not wait for seconds.
var (
	attachHeartbeat  = 30 * time.Second
	attachSilence    = 90 * time.Second
	attachBackoffMin = time.Second
	attachBackoffMax = 5 * time.Minute
	// attachStable is how long an attachment must last for the backoff to start over.
	attachStable = time.Minute
)

// errReplaced ends an attachment another client of the same source took over.
var errReplaced = errors.New("replaced by another client attached for the same source")

func daemonCmd() *cobra.Command {
	var opts scanOptions
	var scheduleSpec string
	var runNow bool
	var retry time.Duration
	cmd := &cobra.Command{
		Use:   "daemon",
		Short: "Stay connected so originals can be downloaded, and rescan on a schedule",
		Long: `Run permanently: stay attached to the server, which can then relay the download of an
original from this machine, and optionally rescan on a schedule.

Downloads are served only for the exact file the server's index describes (source,
path, size and BLAKE3); a file that no longer matches is refused. The server verifies
the bytes before anyone receives them and keeps none. --max-downloads 0 never attaches:
originals then stay on this machine. The daemon reconnects with exponential backoff.

--schedule works as for scan ("03:00" daily, "6h" every six hours); without it the
daemon only serves downloads. Scans keep serving content pulls under --max-pulls.
Run it under systemd, or a container with a restart policy.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if opts.Parallelism <= 0 {
				return errors.New("--parallelism must be positive")
			}
			if downloadOptions.MaxConcurrent < 0 || pullOptions.MaxConcurrent < 0 {
				return errors.New("--max-downloads and --max-pulls must not be negative (0 disables)")
			}
			var next schedule
			if scheduleSpec != "" {
				var err error
				if next, err = parseSchedule(scheduleSpec); err != nil {
					return err
				}
			}
			ctx, stop, caught := scanContext(cmd.Context())
			defer stop()
			var wg sync.WaitGroup
			errs := make(chan error, 2)
			if next != nil {
				wg.Go(func() {
					errs <- runScheduled(ctx, next, runNow, retry, func() error { return runScan(ctx, opts) }, time.Now, sleepCtx)
				})
			}
			if downloadOptions.MaxConcurrent > 0 {
				wg.Go(func() { errs <- keepAttached(ctx, opts.Verbose) })
			} else if next == nil {
				return errors.New("nothing to do: --max-downloads is 0 and there is no --schedule")
			}
			wg.Wait()
			close(errs)
			var err error
			for e := range errs {
				if e != nil && !errors.Is(e, errInterrupted) {
					err = errors.Join(err, e)
				}
			}
			if err == nil && ctx.Err() != nil {
				err = errInterrupted
			}
			return interruptedExit(cmd, err, caught)
		},
	}
	cmd.Flags().StringVar(&scheduleSpec, "schedule", "", `Also scan on a schedule: a time of day ("03:00", local) or an interval ("6h")`)
	cmd.Flags().BoolVar(&runNow, "run-now", false, "With --schedule: scan at startup too, not only at the next slot")
	cmd.Flags().DurationVar(&retry, "retry", 15*time.Minute, "With --schedule: wait this long before trying again after a failed scan")
	cmd.Flags().IntVar(&opts.Parallelism, "parallelism", 4, "Number of concurrent file readers (hashing) of the scheduled scans")
	cmd.Flags().BoolVarP(&opts.Verbose, "verbose", "v", false, "Display every path scanned")
	cmd.Flags().BoolVar(&opts.AllowEmpty, "allow-empty", false, "Accept a source that is now empty although files were indexed (scheduled scans)")
	cmd.Flags().IntVar(&pullOptions.MaxConcurrent, "max-pulls", 2, "Transfers served at once when a scan's server asks for file contents (remote sources); 0 never sends contents")
	cmd.Flags().Uint64Var(&pullOptions.MaxBlobSize, "max-blob-size", 0, "Never send files larger than this many bytes when a scan's server asks for them (0 = no limit)")
	cmd.Flags().IntVar(&downloadOptions.MaxConcurrent, "max-downloads", 2, "Downloads of originals served at once; 0 never attaches to the server")
	cmd.Flags().Uint64Var(&downloadOptions.MaxFileSize, "max-download-size", 0, "Refuse to serve a download of a file larger than this many bytes (0 = no limit)")
	return cmd
}

// keepAttached holds an attachment until ctx ends, reconnecting with
// exponential backoff and jitter after any failure.
func keepAttached(ctx context.Context, verbose bool) error {
	delay := attachBackoffMin
	for ctx.Err() == nil {
		started := time.Now()
		err := attachOnce(ctx, verbose)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(started) >= attachStable {
			delay = attachBackoffMin
		}
		wait := delay
		switch {
		case errors.Is(err, errReplaced), status.Code(err) == codes.Unimplemented:
			// Retrying fast would only fight the other client, or ask a server that cannot.
			wait = attachBackoffMax
		}
		log.Printf("Download attachment ended: %v; attaching again in %s", err, wait.Round(time.Millisecond))
		if !sleepCtx(ctx, wait/10*9+rand.N(wait/5+1)) {
			return nil
		}
		delay = min(delay*2, attachBackoffMax)
	}
	return nil
}

// attachOnce holds one attachment: it serves the server's download requests
// until the stream, or the server's silence, ends it.
func attachOnce(ctx context.Context, verbose bool) error {
	clientDB, err := openClientDB()
	if err != nil {
		return err
	}
	serverAddr, _ := getConfig(clientDB, "server")
	token, _ := getConfig(clientDB, "token")
	tlsStr, _ := getConfig(clientDB, "tls")
	rows, err := clientDB.Query(`SELECT source_code, path FROM sources`)
	if err != nil {
		clientDB.Close()
		return fmt.Errorf("reading sources: %w", err)
	}
	var sources []sourceEntry
	for rows.Next() {
		var s sourceEntry
		if err := rows.Scan(&s.Code, &s.Path); err != nil {
			rows.Close()
			clientDB.Close()
			return fmt.Errorf("scanning source row: %w", err)
		}
		sources = append(sources, s)
	}
	rows.Close()
	clientDB.Close()
	if serverAddr == "" || token == "" {
		return fmt.Errorf("server connection not configured; run 'cafi-client connect --help'")
	}
	if len(sources) == 0 {
		return fmt.Errorf("no sources configured; run 'cafi-client source --help'")
	}

	conn, err := grpc.NewClient(serverAddr, transportCredentials(tlsStr == "true"))
	if err != nil {
		return fmt.Errorf("connecting to server: %w", err)
	}
	defer conn.Close()
	md := metadata.Pairs("authorization", "Bearer "+token)
	streamCtx, cancel := context.WithCancel(metadata.NewOutgoingContext(ctx, md))
	defer cancel()
	stream, err := cafiv1.NewIndexerClient(conn).Attach(streamCtx)
	if err != nil {
		return fmt.Errorf("opening the attach stream: %w", err)
	}

	var sendMu sync.Mutex
	send := func(m *cafiv1.ClientMessage) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(m)
	}
	var codesList []string
	for _, s := range sources {
		codesList = append(codesList, s.Code)
	}
	if err := send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Handshake{Handshake: &cafiv1.Handshake{
		ClientVersion: "v1.0.0", SourceCode: sources[0].Code, SourceCodes: codesList,
		Capabilities:       []string{"download", transfer.Capability},
		MaxConcurrentPulls: uint32(downloadOptions.MaxConcurrent), MaxBlobSize: downloadOptions.MaxFileSize,
	}}}); err != nil {
		return fmt.Errorf("sending handshake: %w", err)
	}
	log.Printf("Attached for downloads (%d source(s))", len(sources))

	downloads := newPullServer(sources, send, downloadOptions.MaxConcurrent, downloadOptions.MaxFileSize, verbose)
	downloads.downloads = true
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	var silent atomic.Bool
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		beat := time.NewTicker(attachHeartbeat)
		check := time.NewTicker(max(time.Millisecond, min(time.Second, attachSilence/4)))
		defer beat.Stop()
		defer check.Stop()
		for {
			select {
			case <-streamCtx.Done():
				return
			case <-beat.C:
				if err := send(&cafiv1.ClientMessage{Message: &cafiv1.ClientMessage_Heartbeat{Heartbeat: &cafiv1.Heartbeat{}}}); err != nil {
					cancel()
					return
				}
			case <-check.C:
				if time.Since(time.Unix(0, last.Load())) > attachSilence {
					silent.Store(true)
					cancel()
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-watchDone
		downloads.cancelAll()
		downloads.wait()
	}()

	for {
		msg, err := stream.Recv()
		if err != nil {
			if silent.Load() {
				return errors.New("the server stopped answering")
			}
			return err
		}
		last.Store(time.Now().UnixNano())
		switch m := msg.GetMessage().(type) {
		case *cafiv1.ServerMessage_PullRequest:
			downloads.handle(m.PullRequest)
		case *cafiv1.ServerMessage_CancelPull:
			downloads.cancel(m.CancelPull.GetRequestId())
		case *cafiv1.ServerMessage_ReadRange:
			downloads.readRange(m.ReadRange)
		case *cafiv1.ServerMessage_CloseTransfer:
			downloads.cancel(m.CloseTransfer.GetRequestId())
		case *cafiv1.ServerMessage_Stop:
			return errReplaced
		}
	}
}
