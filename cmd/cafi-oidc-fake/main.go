// Command cafi-oidc-fake serves a fake OpenID Connect provider for demos and manual testing of Cafi's
// single sign-on. It signs in whoever asks, with no password: NEVER point a production deployment at it,
// and never enable it by default in any configuration.
//
//	cafi-oidc-fake -issuer http://localhost:9000 -redirect-uri http://localhost:8080/auth/callback \
//	    -user alice:alice:alice@example.org:Alice -user bob:bob:bob@example.org:Bob:team
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/VincentChalnot/cafi/internal/oidcfake"
)

// list is a repeatable string flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

// parseUser reads "sub:username:email:name[:group,group]"; username defaults to sub.
func parseUser(spec string) (oidcfake.User, error) {
	f := strings.Split(spec, ":")
	if len(f) < 3 || len(f) > 5 || f[0] == "" {
		return oidcfake.User{}, fmt.Errorf("user %q: want sub:username:email[:name[:group,group]]", spec)
	}
	u := oidcfake.User{Sub: f[0], Username: f[1], Email: f[2], EmailVerified: oidcfake.True()}
	if u.Username == "" {
		u.Username = u.Sub
	}
	if len(f) > 3 {
		u.Name = f[3]
	}
	if len(f) > 4 && f[4] != "" {
		u.Groups = strings.Split(f[4], ",")
	}
	return u, nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "cafi-oidc-fake:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("cafi-oidc-fake", flag.ContinueOnError)
	env := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		return def
	}
	listen := fs.String("listen", env("CAFI_OIDC_FAKE_LISTEN", "127.0.0.1:9000"), "address to listen on (env CAFI_OIDC_FAKE_LISTEN)")
	issuer := fs.String("issuer", env("CAFI_OIDC_FAKE_ISSUER", ""), "public base URL clients reach the provider at (env CAFI_OIDC_FAKE_ISSUER); default http://<listen>")
	clientID := fs.String("client-id", env("CAFI_OIDC_FAKE_CLIENT_ID", "cafi-web"), "OIDC client id")
	clientSecret := fs.String("client-secret", env("CAFI_OIDC_FAKE_CLIENT_SECRET", ""), "OIDC client secret (env CAFI_OIDC_FAKE_CLIENT_SECRET); required")
	groupsInToken := fs.Bool("groups-in-id-token", false, "put the groups in the ID token (otherwise only in userinfo)")
	var users, redirects list
	fs.Var(&users, "user", "an account: sub:username:email[:name[:group,group]] (repeatable, at least one)")
	fs.Var(&redirects, "redirect-uri", "an allowed redirect_uri, exact match (repeatable, at least one)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *clientSecret == "" {
		return errors.New("-client-secret is required: choose one and give the same to Cafi's OIDC configuration")
	}
	if len(users) == 0 || len(redirects) == 0 {
		return errors.New("give at least one -user and one -redirect-uri")
	}
	base := *issuer
	if base == "" {
		base = "http://" + *listen
	}
	p := oidcfake.New(oidcfake.Config{Issuer: strings.TrimRight(base, "/"), ClientID: *clientID, ClientSecret: *clientSecret, RandomKeys: true})
	p.IDTokenGroups = *groupsInToken
	p.AllowedRedirects = redirects
	p.Interactive = true
	for _, spec := range users {
		u, err := parseUser(spec)
		if err != nil {
			return err
		}
		p.AddUser(u)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	srv := &http.Server{Addr: *listen, Handler: p.Handler(), ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sc, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sc)
	}()
	log.Warn("DEMO AND TESTING ONLY: this provider signs in anyone without a password; never use it in production", "issuer", p.Issuer, "listen", *listen, "accounts", len(users))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
