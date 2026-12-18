package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/authn"
	"github.com/VincentChalnot/cafi/internal/config"
	"github.com/spf13/cobra"
)

func authCmd() *cobra.Command {
	c := &cobra.Command{Use: "auth", Short: "OIDC login: check the provider, adopt existing users"}

	var email, subject string
	adopt := &cobra.Command{
		Use:   "adopt --user NAME (--email ADDRESS | --sub SUBJECT)",
		Short: "Make the next login with this e-mail or subject be an existing user",
		Long: `Existing users (the owner of the sources, created before OIDC) have no identity
at the provider. "adopt" records that the next login whose subject (or verified
e-mail) matches is that user, so Vincent signs in once and finds his sources.
A subject is exact. An e-mail counts only if the provider says it is verified, or
declares itself trusted for e-mails (trust_email in the auth file).`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			user, _ := cmd.Flags().GetString("user")
			if user == "" || (email == "" && subject == "") {
				return fmt.Errorf("--user and one of --email or --sub are required")
			}
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			u, err := database.GetUserByName(ctx, user)
			if err != nil {
				return fmt.Errorf("user %q: %w", user, err)
			}
			var e, s *string
			if email != "" {
				e = &email
			}
			if subject != "" {
				s = &subject
			}
			if err := database.AddIdentityLink(ctx, u.ID, s, e); err != nil {
				return err
			}
			fmt.Printf("The next login with %s will be %s.\n", strings.TrimSpace(email+" "+subject), u.Username)
			return nil
		},
	}
	adopt.Flags().String("user", "", "Existing Cafi user")
	adopt.Flags().StringVar(&email, "email", "", "E-mail the person signs in with")
	adopt.Flags().StringVar(&subject, "sub", "", "Subject (sub claim) at the provider")

	check := &cobra.Command{
		Use:   "check",
		Short: "Discover the provider and print what Cafi will use (no secret is printed)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.LoadWithoutDatabase()
			if err != nil {
				return err
			}
			st, err := authn.LoadConfig(cfg.AuthFile, nil)
			if err != nil {
				return err
			}
			if !st.Enabled {
				fmt.Println("OIDC is not configured (CAFI_AUTH_FILE unset or without [auth.oidc]): web tokens only.")
				return nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			p, err := authn.Discover(ctx, st, nil, nil)
			if err != nil {
				return err
			}
			fmt.Printf("issuer:                 %s\n", p.Meta.Issuer)
			fmt.Printf("authorization:          %s\n", p.Meta.AuthorizationEndpoint)
			fmt.Printf("token:                  %s\n", p.Meta.TokenEndpoint)
			fmt.Printf("userinfo:               %s\n", orNone(p.Meta.UserinfoEndpoint))
			fmt.Printf("end session (logout):   %s\n", orNone(p.Meta.EndSessionEndpoint))
			fmt.Printf("device authorization:   %s\n", orNone(p.Meta.DeviceAuthorizationEndpoint))
			fmt.Printf("redirect URI to allow:  %s/auth/callback\n", st.PublicURL)
			fmt.Printf("logout redirect URI:    %s/auth/logout/callback\n", st.PublicURL)
			ids, err := p.KeyIDs(ctx)
			if err != nil {
				return err
			}
			fmt.Printf("JWKS key ids:           %s\n", strings.Join(ids, ", "))
			fmt.Printf("ID token algorithms:    %s\n", strings.Join(p.Meta.IDTokenSigningAlgs, ", "))
			ok := false
			for _, a := range p.Meta.IDTokenSigningAlgs {
				for _, w := range authn.AllowedAlgs {
					if a == w {
						ok = true
					}
				}
			}
			if !ok {
				fmt.Fprintf(os.Stderr, "WARNING: the provider advertises no algorithm Cafi accepts (%s); select a signing key on the provider (HS256 is refused).\n", strings.Join(authn.AllowedAlgs, ", "))
			}
			return nil
		},
	}

	purge := &cobra.Command{
		Use:   "purge-sessions",
		Short: "Delete expired sessions and unfinished logins",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			n, err := database.PurgeSessions(ctx, time.Now())
			if err != nil {
				return err
			}
			fmt.Printf("%d expired sessions deleted.\n", n)
			return nil
		},
	}
	c.AddCommand(adopt, check, purge)
	return c
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}
