package main

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/testdb"
)

// run executes a command against the test database and returns what it printed.
func run(t *testing.T, c *cobra.Command, args ...string) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	c.SetArgs(args)
	c.SilenceUsage, c.SilenceErrors = true, true
	err := c.Execute()
	_ = w.Close()
	os.Stdout = old
	out, _ := io.ReadAll(r)
	return string(out), err
}

func TestGrantCommandsAndTheAuditTrailOfTheOperator(t *testing.T) {
	pool, dsn := testdb.PoolDSN(t)
	t.Setenv("DATABASE_URL", dsn)
	t.Setenv("CAFI_JWT_SECRET", strings.Repeat("s", 40))
	ctx := context.Background()
	d := db.New(pool)
	if err := d.RunMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	vid, _ := d.CreateUser(ctx, "vincent")
	if _, err := d.CreateUser(ctx, "partner"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateSource(ctx, vid, "home", 0, nil); err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		c    *cobra.Command
		args []string
	}{
		{groupCmd(), []string{"add", "household"}},
		{groupCmd(), []string{"join", "household", "partner"}},
		{grantCmd(), []string{"add", "--group", "household", "--source", "home", "--role", "curator", "--note", "the household"}},
		{grantCmd(), []string{"add", "--user", "partner", "--source", "home", "--path", "Perso", "--deny", "--all"}},
		{policyCmd(), []string{"owner_priority", "--source", "home"}},
		{userCmdForTest(), []string{"disable", "partner"}},
		{userCmdForTest(), []string{"enable", "partner"}},
		{webtokenCmd(), []string{"create", "partner", "--name", "laptop", "--narrow", "home:docs:browse"}},
		{webtokenCmd(), []string{"revoke", "partner", "laptop"}},
	}
	for _, s := range steps {
		if _, err := run(t, s.c, s.args...); err != nil {
			t.Fatalf("%s %v: %v", s.c.Use, s.args, err)
		}
	}

	out, err := run(t, grantCmd(), "list", "--effective", "--user", "partner")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"home (vincent)", "allow browse,content,decide,plan on the whole source (granted to group household)",
		"DENY ", "on Perso (granted to user partner)", "except Perso"} {
		if !strings.Contains(out, want) {
			t.Errorf("effective rights lack %q:\n%s", want, out)
		}
	}
	if out, _ := run(t, grantCmd(), "list", "--source", "home"); !strings.Contains(out, "the household") || !strings.Contains(out, "DENY") {
		t.Errorf("grant list:\n%s", out)
	}
	// A policy that does not exist, a role that does not exist, a permission that does not.
	if _, err := run(t, policyCmd(), "quorum", "--source", "home"); err == nil {
		t.Error("quorum is not implemented and says so")
	}
	if _, err := run(t, grantCmd(), "add", "--user", "partner", "--source", "home", "--role", "boss"); err == nil {
		t.Error("an unknown role was accepted")
	}
	if _, err := run(t, grantCmd(), "add", "--user", "partner", "--group", "household", "--source", "home", "--all"); err == nil {
		t.Error("a grant for a user and a group at once")
	}
	if _, err := run(t, grantCmd(), "rm", "999"); err == nil {
		t.Error("removing a grant that does not exist")
	}
	if _, err := run(t, grantCmd(), "rm", "1"); err != nil {
		t.Fatal(err)
	}

	// Each administrative action left one row, from the command line, without secrets.
	want := map[string]int{"source_added": 0, "grant_added": 2, "grant_removed": 1, "policy_changed": 1, "user_disabled": 1, "user_enabled": 1, "token_created": 1, "token_revoked": 1}
	rows, err := pool.Query(ctx, `SELECT action, via, subject::text FROM audit_log`)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for rows.Next() {
		var action, via, subject string
		if err := rows.Scan(&action, &via, &subject); err != nil {
			t.Fatal(err)
		}
		got[action]++
		if via != "cli" {
			t.Errorf("%s via %q", action, via)
		}
		if strings.Contains(subject, "eyJ") {
			t.Errorf("%s: a token in the audit log: %s", action, subject)
		}
	}
	rows.Close()
	for action, n := range want {
		if n > 0 && got[action] != n {
			t.Errorf("%s: %d rows, want %d", action, got[action], n)
		}
	}
	// The log refuses to be changed, and the retention command refuses to shorten it silently.
	if _, err := pool.Exec(ctx, `UPDATE audit_log SET action = 'x'`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("the audit log can be updated: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM audit_log`); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("the audit log can be emptied: %v", err)
	}
	if _, err := run(t, auditCmd(), "purge", "--older-than", "30d"); err == nil {
		t.Error("a retention under 400 days was accepted silently")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO audit_log (at, via, action) VALUES (now() - interval '500 days', 'system', 'old')`); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, auditCmd(), "purge", "--older-than", "400d"); err != nil {
		t.Fatal(err)
	}
	var old int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE action = 'old'`).Scan(&old)
	if old != 0 {
		t.Error("the old row was not purged")
	}
	if n := 0; pool.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE action = 'audit_purged'`).Scan(&n) != nil || n != 1 {
		t.Errorf("the purge itself is not in the log: %d", n)
	}
	// A disabled user was cut off and a re-enabled one is back.
	u, _ := d.GetUserByName(ctx, "partner")
	if u.DisabledAt != nil {
		t.Error("the partner is still disabled")
	}
}

func userCmdForTest() *cobra.Command {
	c := &cobra.Command{Use: "user"}
	c.AddCommand(accountToggles()...)
	return c
}
