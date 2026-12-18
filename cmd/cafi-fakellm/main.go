// Command cafi-fakellm runs the deterministic fake OpenAI-compatible server as
// a standalone process (docker compose, manual runs). See internal/fakellm.
package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/VincentChalnot/cafi/internal/fakellm"
	"github.com/spf13/cobra"
)

func main() {
	var listen, script string
	var latency time.Duration
	cmd := &cobra.Command{
		Use:   "cafi-fakellm",
		Short: "Run the fake OpenAI-compatible LLM server used by Cafi tests",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			s := fakellm.New()
			if script != "" {
				var err error
				if s, err = fakellm.LoadScript(script); err != nil {
					return err
				}
			}
			if latency > 0 {
				s.SetLatency(latency)
			}
			log.Printf("fake LLM listening on %s", listen)
			srv := &http.Server{Addr: listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
			return srv.ListenAndServe()
		},
	}
	cmd.Flags().StringVar(&listen, "listen", ":8089", "Listen address")
	cmd.Flags().StringVar(&script, "script", "", "JSON script file (see internal/fakellm.ScriptFile)")
	cmd.Flags().DurationVar(&latency, "latency", 0, "Delay every answer by this duration")
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
