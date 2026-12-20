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
	"github.com/VincentChalnot/cafi/internal/fixtures"
	"github.com/spf13/cobra"
)

func main() {
	var listen, script, manifest string
	var latency time.Duration
	var oracle fakellm.OracleOptions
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
			if manifest != "" {
				m, err := fixtures.LoadManifest(manifest)
				if err != nil {
					return err
				}
				s.UseOracle(fakellm.NewOracle(m, oracle))
				log.Printf("answering classification requests from %s (seed %d)", manifest, oracle.Seed)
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
	cmd.Flags().StringVar(&manifest, "manifest", "", "Fixtures manifest: answer folder and file classification requests like an imperfect model that has read it (see docs/testing.md)")
	cmd.Flags().Uint64Var(&oracle.Seed, "seed", 42, "With --manifest: seed of the noise (same seed, same answers)")
	cmd.Flags().Float64Var(&oracle.DisagreeRate, "disagree-rate", 0.10, "With --manifest: share of folders answered wrongly")
	cmd.Flags().Float64Var(&oracle.LowConfidenceRate, "low-confidence-rate", 0.20, "With --manifest: share of right answers given with a confidence under 0.6")
	cmd.Flags().Float64Var(&oracle.AliasRate, "alias-rate", 0.25, "With --manifest: share of right themes worded as a synonym of the label")
	cmd.Flags().Float64Var(&oracle.InvalidRate, "invalid-rate", 0.02, "With --manifest: share of requests whose first answer is cut off")
	cmd.Flags().DurationVar(&latency, "latency", 0, "Delay every answer by this duration")
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
