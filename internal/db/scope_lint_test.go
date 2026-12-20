package db

import (
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Every exported method of DB is either a data function that returns rows a user may
// see, and then it takes the caller's authz.Scope (so that a forgotten check does not
// compile), or it is listed here with the reason it has none. A new method fails this
// test until it is put in one of the two lists: that is the point.

var scopedMethods = []string{
	"AddSpaceFile",
	"AddSpaceFolder",
	"FileFor",
	"OwnFile",
	"SourceCodesByID",
	"SetProjectState",
	"VisibleDependencyUses",
	"ProjectCatalogueStats",
	"UndoDecision",
	"UndoBatch",
	"ListConflicts",
	"ConflictOn",
	"ListAudit",
	"ClassificationProgress",
	"ClassifyQueueFor",
	"CountFolders",
	"DecisionReasons",
	"Decisions",
	"DescendantsForExport",
	"EmbedStats",
	"EnqueueClassificationFor",
	"FileDecisions",
	"GetBlobDetail",
	"GetFolderByID",
	"GetFolderByPath",
	"GetIndexStats",
	"GetSourceFolderState",
	"LastRescan",
	"ListChildFolders",
	"ListFolderFiles",
	"CountFolderFiles",
	"FolderAncestors",

	"ListIndexFailures",
	"ListReview",
	"ListSourcesWithStats",
	"PrioritizeSubtreeFor",
	"ReviewCounts",
	"Search",
	"SearchFolders",
	"SearchFused",
	"SourceIDsByCode",
	"VisibleThemeUses",
}

// scopedByFilter take their scope inside a filter struct.
var scopedByFilter = []string{"ListProjects"}

var unscopedMethods = map[string]string{
	"RebuildFoldersWithHook":       "system pipeline: publish folder statistics and notify rescan workers",
	"BrowseSpace":                  "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"CreateSpace":                  "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"DeleteSpace":                  "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"GetSpace":                     "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"ListSpaces":                   "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"OwnedSpace":                   "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"RemoveSpaceItem":              "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"RemoveSpaceMember":            "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"RenameSpace":                  "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"SearchShared":                 "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"SetSpaceMember":               "spaces: the caller's id is bound in SQL to the owner or the membership (space_access, space_files); a space or a file that is not theirs does not exist for them",
	"TidyNodes":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"TidyTaxonomy":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ImmichFolders":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"MarkTidyStale":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RecordTidyStale":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SourceSeen":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"UserNames":                    "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"NextBatchID":                  "administration: attribution plumbing, no rows",
	"HasConflict":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SourceOwner":                  "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"TaxonomyOwner":                "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"SetUserDisabled":              "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"Audit":                        "audit: appends a row",
	"PurgeAudit":                   "audit: the explicit retention command",
	"ActivateModel":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ActiveModel":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"AddIdentityLink":              "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"AddTokenSources":              "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"AssignLabel":                  "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"AwaitSource":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"BlocksToEmbed":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"CategoryByName":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ChildDecisions":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClaimClassification":          "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClaimEmbedBatch":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClaimLocal":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClaimPull":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClaimStaged":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClassifyCounts":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ClassifyPending":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ConsumeAuthFlow":              "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"ConsumeIdentityLink":          "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"ContentChars":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"CountEmbeddingCandidates":     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"CreateAuthFlow":               "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"CreateCategory":               "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"CreateSession":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"CreateSource":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"CreateToken":                  "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"CreateUser":                   "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"CreateWebToken":               "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"CurrentDecision":              "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"DeleteFilePathsBySource":      "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"DeferClaim":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"DeleteSession":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"DeleteSessionsOfUser":         "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"DeleteSource":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"DeleteSourceByID":             "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"DeleteToken":                  "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"DeleteUser":                   "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"DependencyUses":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Down":                         "schema and connection",
	"EmbedCountsAll":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"EnqueueBlob":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"EnqueueClassification":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"EnqueueEmbeddings":            "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"EnsureModel":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"EnsureVectorIndex":            "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FailEmbed":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FileExcerpts":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FilenameOf":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FindModel":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FinishClassification":         "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FolderExcerpts":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FolderFileList":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"FolderOf":                     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"GetAllTokens":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"GetCoherence":                 "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"GetLLMState":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"GetEmbeddingServiceState":     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"GetSession":                   "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"GetSourceCodeToID":            "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"GetSourceID":                  "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"GetTokenByID":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"GetTokenID":                   "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"GetUser":                      "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"GetUserByName":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"GetUserID":                    "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"GetWebTokenByJTI":             "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"HardFailEmbed":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"HasMetadata":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"HasOpenFlag":                  "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"HasVectorIndex":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"HumanDecisions":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"InsertDecision":               "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"LLMDecisionFor":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"LabelEmbeddings":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"LatestByPrompt":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"LinkIdentity":                 "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"ListChildFoldersUnscoped":     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ListSources":                  "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"ListUsers":                    "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"ListWebTokens":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"LoadScope":                    "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"MarkDone":                     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"MarkFailed":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"MarkFileDeleted":              "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"MarkIndexChanged":             "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"MarkSkipped":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"MarkStaged":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"MergeCategories":              "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"MergeCategoriesRecorded":      "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"MoveLabelRecorded":            "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"GetTaxonomyChange":            "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"UndoTaxonomyChange":           "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"NearestHumanDecisions":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"PDFSample":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Ping":                         "schema and connection",
	"PolicySweep":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"PrioritizeSubtree":            "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"PromptVersions":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ProvisionUser":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"PurgeSessions":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"QueryFilePaths":               "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"QueueCounts":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RebuildFolders":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ReclaimStale":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ReclaimStaleClassifications":  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ReclaimStaleEmbeds":           "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RecordError":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RecordRun":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RefreshToken":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"Reindex":                      "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Release":                      "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ReleaseClassification":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ReleaseEmbed":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RemoveTokenSources":           "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"RenewEmbedClaims":             "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RenameCategory":               "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"Requeue":                      "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Rescan":                       "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RescanCount":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ResetClassificationsInFlight": "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ResetEmbedInFlight":           "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ResetInFlight":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ResolveSource":                "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"Retry":                        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RetryClassification":          "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RetryFailedEmbeddings":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"RevokeWebToken":               "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"RunMigrations":                "schema and connection",
	"SaveSignature":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SetCategoryStatus":            "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"SetLLMState":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SetEmbeddingServiceState":     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SetWebTokenNarrow":            "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"EnqueuePreview":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"PreviewCandidates":            "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ProjectStatesOf":              "one node the caller reached through a scoped function and holds the permission on (checked by the handler)",
	"ArchivedProjects":             "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SkippedNoProcessor":           "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"SnapshotFolder":               "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"OwnerSourceIDs":               "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"SourceStrategies":             "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"LocalSourceRoot":              "download of an original: the root of a source the server itself reads, asked only after FileFor resolved the caller's right to the exact file; returns no row a user sees",
	"SourcesNeedingFolders":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"StaleProcessors":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Status":                       "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"StoreEmbeddings":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"StoreClaimResult":             "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"StoreResult":                  "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Taxonomy":                     "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"ThemeUses":                    "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Touch":                        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"TouchIdentity":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"TouchSession":                 "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"TouchSourceSeen":              "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"BeginSourceSync":              "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"AddSourceSyncProgress":        "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"EndSourceSync":                "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"InterruptSourceSyncs":         "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"TouchWebToken":                "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"UniqueUsername":               "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"UnqueuedBlobs":                "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"Up":                           "schema and connection",
	"UpdateSource":                 "administration: sources and machine tokens (operator or administrator, no archive rows)",
	"UpsertBlob":                   "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"UpsertCoherence":              "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"UpsertFilePath":               "scan ingestion (machine tokens): writes what a client reports, reads nothing back for a user",
	"UpsertLabelEmbeddings":        "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"UserByIdentity":               "accounts, identities, sessions and web tokens (who a caller is, not what they see)",
	"Vocabulary":                   "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"WakeAwaiting":                 "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",
	"WakeLocalAwaiting":            "system pipelines (indexing, embedding, classification, folders, rescan, duplicates): run as the system on every source",

	// The stored current decision of the folders (a derived table, D301).
	"RebuildFolderCurrentDecisions": "maintenance command: recomputes a derived table for one source or all, as the system",
	"FolderCurrentDecisionsDrift":   "maintenance command: counts the folders where a derived table differs from the history, as the system",
}

func TestDataFunctionsTakeAScope(t *testing.T) {
	scopeType := reflect.TypeOf(authz.Scope{})
	typ := reflect.TypeOf(&DB{})
	scoped := map[string]bool{}
	for _, n := range scopedMethods {
		scoped[n] = true
	}
	for _, n := range scopedByFilter {
		scoped[n] = true
	}
	var unknown []string
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		if slices.Contains(scopedByFilter, m.Name) {
			continue
		}
		takesScope := false
		for j := 1; j < m.Type.NumIn(); j++ {
			if m.Type.In(j) == scopeType {
				takesScope = true
			}
		}
		_, exempt := unscopedMethods[m.Name]
		switch {
		case scoped[m.Name] && !takesScope:
			t.Errorf("DB.%s returns rows a user may see and takes no authz.Scope", m.Name)
		case scoped[m.Name] && exempt:
			t.Errorf("DB.%s is both scoped and exempt", m.Name)
		case !scoped[m.Name] && !exempt:
			unknown = append(unknown, m.Name)
		case exempt && takesScope:
			t.Errorf("DB.%s takes a Scope but is listed as unscoped: move it to scopedMethods", m.Name)
		}
	}
	sort.Strings(unknown)
	if len(unknown) > 0 {
		t.Errorf("new DB methods to classify in scope_lint_test.go (a Scope parameter if they return rows a user may see, else a reason): %s", strings.Join(unknown, ", "))
	}
	// Listed but gone: keep the lists honest.
	for _, n := range scopedMethods {
		if _, ok := typ.MethodByName(n); !ok {
			t.Errorf("scopedMethods lists DB.%s, which does not exist", n)
		}
	}
	for n := range unscopedMethods {
		if _, ok := typ.MethodByName(n); !ok {
			t.Errorf("unscopedMethods lists DB.%s, which does not exist", n)
		}
	}
	// ListProjects takes its scope in the filter.
	if f, ok := reflect.TypeOf(ProjectFilter{}).FieldByName("Scope"); !ok || f.Type != scopeType {
		t.Error("ProjectFilter must carry the caller's Scope")
	}
}
