package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/spf13/cobra"
)

// cliAudit records what the operator did through the command line.
func cliAudit(ctx context.Context, database *db.DB, action string, source int, subject map[string]any) {
	e := db.AuditEntry{Via: "cli", Action: action, Subject: subject}
	if source > 0 {
		e.SourceID = &source
	}
	if err := database.Audit(ctx, e); err != nil {
		fmt.Fprintf(os.Stderr, "warning: the audit log could not be written: %v\n", err)
	}
}

// accountToggles are the user subcommands that disable and enable an account.
func accountToggles() []*cobra.Command {
	toggle := func(use string, disable bool, short string) *cobra.Command {
		return &cobra.Command{
			Use: use + " <username>", Short: short, Args: cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				ctx := context.Background()
				database, pool, _, err := initDB(ctx)
				if err != nil {
					return err
				}
				defer pool.Close()
				u, err := database.GetUserByName(ctx, args[0])
				if err != nil {
					return fmt.Errorf("user %q: %w", args[0], err)
				}
				if err := database.SetUserDisabled(ctx, u.ID, disable); err != nil {
					return err
				}
				action := "user_enabled"
				if disable {
					action = "user_disabled"
				}
				cliAudit(ctx, database, action, 0, map[string]any{"username": u.Username})
				fmt.Printf("%s: %s\n", args[0], map[bool]string{true: "disabled (sessions ended, tokens refused)", false: "enabled"}[disable])
				return nil
			},
		}
	}
	return []*cobra.Command{toggle("disable", true, "Disable an account: sessions end and tokens stop working"), toggle("enable", false, "Enable an account again")}
}

func policyCmd() *cobra.Command {
	var source, owner string
	c := &cobra.Command{
		Use:   "policy <last_writer|owner_priority|quorum> --source CODE",
		Short: "What happens when two people decide the same folder of a source",
		Long: `last_writer (default): the latest human decision wins, disagreements are listed as conflicts.
owner_priority: a decision of the owner (or an administrator) of the source outranks the others until
they change it. quorum is not implemented yet.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch args[0] {
			case "last_writer", "owner_priority":
			case "quorum":
				return fmt.Errorf("the quorum policy is not implemented yet")
			default:
				return fmt.Errorf("policy must be last_writer or owner_priority")
			}
			if source == "" {
				return fmt.Errorf("--source is required")
			}
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			id, err := database.ResolveSource(ctx, source, owner)
			if err != nil {
				return err
			}
			if err := database.SetDecisionPolicy(ctx, id, args[0]); err != nil {
				return err
			}
			cliAudit(ctx, database, "policy_changed", id, map[string]any{"policy": args[0]})
			fmt.Printf("%s: %s\n", source, args[0])
			return nil
		},
	}
	c.Flags().StringVar(&source, "source", "", "Source code")
	c.Flags().StringVar(&owner, "owner", "", "Owner of the source, when two users have a source of that code")
	return c
}

// minAuditRetention is the shortest the log is ever kept without saying so.
const minAuditRetention = 400 * 24 * time.Hour

func auditCmd() *cobra.Command {
	c := &cobra.Command{Use: "audit", Short: "The audit log"}
	var olderThan string
	var allowShort bool
	purge := &cobra.Command{
		Use:   "purge --older-than 400d",
		Short: "Delete audit rows older than the retention period (the only way a row leaves the log)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			d, err := parseDays(olderThan)
			if err != nil {
				return err
			}
			if d < minAuditRetention && !allowShort {
				return fmt.Errorf("the audit log is kept at least 400 days; --allow-short says you mean it")
			}
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			cutoff := time.Now().Add(-d)
			n, err := database.PurgeAudit(ctx, cutoff)
			if err != nil {
				return err
			}
			cliAudit(ctx, database, "audit_purged", 0, map[string]any{"before": cutoff.UTC().Format(time.RFC3339), "rows": n})
			fmt.Printf("%d rows older than %s deleted\n", n, olderThan)
			return nil
		},
	}
	purge.Flags().StringVar(&olderThan, "older-than", "", "Age, such as 400d")
	purge.Flags().BoolVar(&allowShort, "allow-short", false, "Allow a retention shorter than 400 days")
	_ = purge.MarkFlagRequired("older-than")
	c.AddCommand(purge)
	return c
}

func parseDays(s string) (time.Duration, error) {
	var n int
	if _, err := fmt.Sscanf(s, "%dd", &n); err != nil || n < 0 {
		return 0, fmt.Errorf("%q is not a number of days such as 400d", s)
	}
	return time.Duration(n) * 24 * time.Hour, nil
}
