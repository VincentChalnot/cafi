package db

import (
	"context"
	"os"
	"strings"
	"testing"
)

// Sessions of the server's pool run with JIT off and custom plans unless the connection string says otherwise.
func TestNewPoolSessionSettings(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if testing.Short() || url == "" {
		t.Skip("needs a database (DATABASE_URL, not -short)")
	}
	ctx := context.Background()
	show := func(url string) (jit, plans string) {
		pool, err := NewPool(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		if err := pool.QueryRow(ctx, `SELECT current_setting('jit'), current_setting('plan_cache_mode')`).Scan(&jit, &plans); err != nil {
			t.Fatal(err)
		}
		return jit, plans
	}
	if jit, plans := show(url); jit != "off" || plans != "force_custom_plan" {
		t.Errorf("jit %q, plan_cache_mode %q", jit, plans)
	}
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	if jit, plans := show(url + sep + "jit=on&plan_cache_mode=auto"); jit != "on" || plans != "auto" {
		t.Errorf("explicit settings were overridden: jit %q, plan_cache_mode %q", jit, plans)
	}
}
