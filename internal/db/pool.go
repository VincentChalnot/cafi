package db

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// sessionSettings are the PostgreSQL parameters every session of the server's pool starts with, unless the
// connection string sets them itself (`?jit=on`). D289 gives the reasons.
//
//   - jit=off: the API's queries are short and repeated; compiling one that the planner thinks costly
//     (a lateral join to the current decision of each of a hundred thousand folders) took longer than running it.
//   - plan_cache_mode=force_custom_plan: pgx prepares every statement, and from the sixth execution on PostgreSQL
//     may keep a generic plan (the parameters unknown). For a query whose cost depends on the value (a folder of
//     80 000 files against a folder of ten) it picked a nested loop planned for 40 rows.
var sessionSettings = map[string]string{
	"jit":             "off",
	"plan_cache_mode": "force_custom_plan",
}

// NewPool opens the connection pool of the server and its commands.
func NewPool(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	for k, v := range sessionSettings {
		if _, set := cfg.ConnConfig.RuntimeParams[k]; !set {
			cfg.ConnConfig.RuntimeParams[k] = v
		}
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}
