package db

import "github.com/VincentChalnot/cafi/internal/authz"

// DuplicateLocationsVisible authorizes all secondary locations as they were
// when the decision was made. Do not look up a mutable code, cluster or path.
// A legacy record without qualified locations needs the unrestricted owner;
// an empty array marks ambiguous pre-isolation history, never shown.
func DuplicateLocationsVisible(sc authz.Scope, bind func(any) string, column string) string {
	cond := sc.Cond(authz.Browse, bind, "loc.source_id", "loc.folder")
	legacy := ""
	if sc.Unrestricted() {
		legacy = column + " IS NULL OR "
	}
	return "(" + legacy + "(" + column + " IS NOT NULL AND " + column + ` <> '[]' AND NOT EXISTS (
		SELECT FROM jsonb_to_recordset(` + column + `) AS loc(source_id int, folder text)
		 WHERE NOT (` + cond + `))))`
}
