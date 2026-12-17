package main

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/VincentChalnot/cafi/internal/authz"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/spf13/cobra"
)

// permsFrom resolves --role, --perm and --all into permissions.
func permsFrom(role, perms string, all bool) ([]authz.Perm, error) {
	var out []authz.Perm
	switch {
	case all:
		out = authz.All
	case role != "":
		r, ok := authz.Roles[role]
		if !ok {
			return nil, fmt.Errorf("unknown role %q (viewer, reader, curator, approver, admin)", role)
		}
		out = r
	case perms != "":
		for _, p := range strings.Split(perms, ",") {
			perm, err := authz.ParsePerm(p)
			if err != nil {
				return nil, err
			}
			out = append(out, perm)
		}
	default:
		return nil, fmt.Errorf("give --role, --perm or --all")
	}
	return out, nil
}

func formatGrant(g db.GrantRow) string {
	effect := "allow"
	if g.Deny {
		effect = "DENY "
	}
	path := g.Prefix
	if path == "" {
		path = "(whole source)"
	}
	note := ""
	if g.Note != "" {
		note = "  # " + g.Note
	}
	return fmt.Sprintf("%5d  %-5s %-8s %s of %s: %s%s", g.ID, effect, g.Principal(), path, g.SourceCode+" ("+g.Owner+")", strings.Join(g.Perms, ","), note)
}

func grantCmd() *cobra.Command {
	c := &cobra.Command{Use: "grant", Short: "Who may see and do what (spec 11 §5)"}

	var user, group, source, owner, path, role, perms, note string
	var all, deny bool
	add := &cobra.Command{
		Use:   "add (--user NAME | --group NAME) --source CODE [--path PREFIX] (--role ROLE | --perm LIST | --all) [--deny]",
		Short: "Grant or deny access to a source or a subtree",
		Long: `A grant is allow or deny. Deny always wins: a deny on Perso hides Perso/** whatever else
the user is granted, directly or through a group. A hidden subtree is not shown at all
and the totals of the folders above it leave it out. Roles: viewer = browse;
reader = browse+content; curator = reader+decide+plan; approver = curator+approve;
admin = all. The owner of a source is its administrator without any grant.

  cafi-server grant add --group household --source home --role curator
  cafi-server grant add --user partner --source home --path Perso --deny --all`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if (user == "") == (group == "") {
				return fmt.Errorf("give exactly one of --user and --group")
			}
			if source == "" {
				return fmt.Errorf("--source is required")
			}
			ps, err := permsFrom(role, perms, all)
			if err != nil {
				return err
			}
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			sid, err := database.ResolveSource(ctx, source, owner)
			if err != nil {
				return err
			}
			g := db.NewGrant{SourceID: sid, Prefix: path, Deny: deny, Perms: ps, Note: note}
			if user != "" {
				u, err := database.GetUserByName(ctx, user)
				if err != nil {
					return fmt.Errorf("user %q: %w", user, err)
				}
				g.UserID = &u.ID
			} else {
				gr, err := database.GroupByName(ctx, group)
				if err != nil {
					return fmt.Errorf("group %q does not exist (cafi-server group add)", group)
				}
				g.GroupID = &gr.ID
			}
			id, err := database.AddGrant(ctx, g)
			if err != nil {
				return err
			}
			cliAudit(ctx, database, "grant_added", sid, map[string]any{"grant_id": id, "principal": firstNonEmpty(user, group), "deny": deny, "permissions": ps, "path": path})
			fmt.Printf("grant %d recorded\n", id)
			return nil
		},
	}
	add.Flags().StringVar(&user, "user", "", "User")
	add.Flags().StringVar(&group, "group", "", "Group")
	add.Flags().StringVar(&source, "source", "", "Source code")
	add.Flags().StringVar(&owner, "owner", "", "Owner of the source, when two users have a source of that code")
	add.Flags().StringVar(&path, "path", "", "Folder prefix (whole path elements); default the whole source")
	add.Flags().StringVar(&role, "role", "", "viewer, reader, curator, approver or admin")
	add.Flags().StringVar(&perms, "perm", "", "Comma-separated permissions: browse, content, decide, plan, approve, admin")
	add.Flags().BoolVar(&all, "all", false, "Every permission")
	add.Flags().BoolVar(&deny, "deny", false, "Deny instead of allow (a hidden subtree)")
	add.Flags().StringVar(&note, "note", "", "Why")

	var lUser, lGroup, lSource, lOwner string
	var effective bool
	list := &cobra.Command{
		Use:   "list [--user NAME | --group NAME | --source CODE | --effective --user NAME]",
		Short: "List grants, or what a user can do per source and where it comes from",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			if effective {
				if lUser == "" {
					return fmt.Errorf("--effective needs --user")
				}
				return printEffective(ctx, database, lUser)
			}
			var f db.GrantFilter
			if lUser != "" {
				u, err := database.GetUserByName(ctx, lUser)
				if err != nil {
					return fmt.Errorf("user %q: %w", lUser, err)
				}
				f.UserID = u.ID
			}
			if lGroup != "" {
				g, err := database.GroupByName(ctx, lGroup)
				if err != nil {
					return fmt.Errorf("group %q: %w", lGroup, err)
				}
				f.GroupID = g.ID
			}
			if lSource != "" {
				if f.SourceID, err = database.ResolveSource(ctx, lSource, lOwner); err != nil {
					return err
				}
			}
			rows, err := database.ListGrants(ctx, f)
			if err != nil {
				return err
			}
			if len(rows) == 0 {
				fmt.Println("no grant (owners are administrators of their sources without one)")
			}
			for _, g := range rows {
				fmt.Println(formatGrant(g))
			}
			return nil
		},
	}
	list.Flags().StringVar(&lUser, "user", "", "Only this user's grants")
	list.Flags().StringVar(&lGroup, "group", "", "Only this group's grants")
	list.Flags().StringVar(&lSource, "source", "", "Only this source")
	list.Flags().StringVar(&lOwner, "owner", "", "Owner of the source")
	list.Flags().BoolVar(&effective, "effective", false, "What the user can do, per source, with the origin of each right")

	rm := &cobra.Command{
		Use:   "rm <id>",
		Short: "Remove a grant",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var id int64
			if _, err := fmt.Sscan(args[0], &id); err != nil {
				return fmt.Errorf("grant id %q is not a number", args[0])
			}
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			if err := database.DeleteGrant(ctx, id); err != nil {
				return fmt.Errorf("grant %d: %w", id, err)
			}
			cliAudit(ctx, database, "grant_removed", 0, map[string]any{"grant_id": id})
			fmt.Printf("grant %d removed\n", id)
			return nil
		},
	}
	c.AddCommand(add, list, rm)
	return c
}

// printEffective prints, per source, what a user can do and where each right comes from.
func printEffective(ctx context.Context, database *db.DB, username string) error {
	u, err := database.GetUserByName(ctx, username)
	if err != nil {
		return fmt.Errorf("user %q: %w", username, err)
	}
	sc, err := database.LoadScope(ctx, u.ID, nil, false)
	if err != nil {
		return err
	}
	owned, err := database.SourcesOf(ctx, u.ID)
	if err != nil {
		return err
	}
	grants, err := database.EffectiveGrants(ctx, u.ID)
	if err != nil {
		return err
	}
	labels, err := database.SourceLabels(ctx)
	if err != nil {
		return err
	}
	if u.DisabledAt != nil {
		fmt.Println("The account is DISABLED: nothing below is reachable.")
	}
	ids := map[int]bool{}
	for _, s := range owned {
		ids[s.ID] = true
	}
	for _, g := range grants {
		ids[g.SourceID] = true
	}
	var order []int
	for id := range ids {
		order = append(order, id)
	}
	slices.Sort(order)
	if len(order) == 0 {
		fmt.Printf("%s has no source and no grant: nothing is visible.\n", username)
		return nil
	}
	for _, id := range order {
		fmt.Printf("%s\n", labels[id])
		for _, s := range owned {
			if s.ID == id {
				fmt.Println("    owner: administrator of the whole source (implicit)")
			}
		}
		for _, g := range grants {
			if g.SourceID == id {
				via := "granted to " + g.Principal()
				fmt.Printf("    %s\n", strings.TrimSpace(formatGrantLine(g, via)))
			}
		}
		for _, p := range authz.All {
			roots, holes := sc.Roots(p, id), sc.Holes(p, id)
			if len(roots) == 0 {
				fmt.Printf("    %-8s no\n", p)
				continue
			}
			where := "the whole source"
			if len(roots) != 1 || roots[0] != "" {
				where = "only " + strings.Join(roots, ", ")
			}
			if len(holes) > 0 {
				where += ", except " + strings.Join(holes, ", ")
			}
			fmt.Printf("    %-8s %s\n", p, where)
		}
	}
	return nil
}

func formatGrantLine(g db.GrantRow, via string) string {
	effect := "allow"
	if g.Deny {
		effect = "DENY"
	}
	path := g.Prefix
	if path == "" {
		path = "the whole source"
	}
	return fmt.Sprintf("%s %s on %s (%s)", effect, strings.Join(g.Perms, ","), path, via)
}

func groupCmd() *cobra.Command {
	c := &cobra.Command{Use: "group", Short: "Groups of users"}
	add := &cobra.Command{
		Use: "add <name>", Short: "Create a group", Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			id, err := database.EnsureGroup(ctx, args[0], "local")
			if err != nil {
				return err
			}
			fmt.Printf("group %s (%d)\n", args[0], id)
			return nil
		},
	}
	member := func(use string, in bool) *cobra.Command {
		return &cobra.Command{
			Use: use + " <group> <user>", Short: "Put a user in a group by hand, or take them out", Args: cobra.ExactArgs(2),
			RunE: func(cmd *cobra.Command, args []string) error {
				ctx := context.Background()
				database, pool, _, err := initDB(ctx)
				if err != nil {
					return err
				}
				defer pool.Close()
				g, err := database.GroupByName(ctx, args[0])
				if err != nil {
					return fmt.Errorf("group %q does not exist (cafi-server group add)", args[0])
				}
				u, err := database.GetUserByName(ctx, args[1])
				if err != nil {
					return fmt.Errorf("user %q: %w", args[1], err)
				}
				return database.SetMember(ctx, g.ID, u.ID, in)
			},
		}
	}
	list := &cobra.Command{
		Use: "list", Short: "Groups and their members", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := context.Background()
			database, pool, _, err := initDB(ctx)
			if err != nil {
				return err
			}
			defer pool.Close()
			gs, err := database.ListGroups(ctx)
			if err != nil {
				return err
			}
			for _, g := range gs {
				ms, err := database.GroupMembers(ctx, g.ID)
				if err != nil {
					return err
				}
				fmt.Printf("%-20s %-5s %s\n", g.Name, g.Origin, strings.Join(ms, ", "))
			}
			return nil
		},
	}
	c.AddCommand(add, member("join", true), member("leave", false), list)
	return c
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
