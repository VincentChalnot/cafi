package fixtures

import (
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/VincentChalnot/cafi/internal/markers"
)

// withoutDependencyDirs is the marker table as it was before dependency
// directories: node_modules and the virtualenvs skipped, nothing else.
func withoutDependencyDirs(t *testing.T) *markers.Set {
	t.Helper()
	var names []string
	for _, d := range markers.Default().DependencyDirs() {
		names = append(names, d.Name)
	}
	f := filepath.Join(t.TempDir(), "before.yaml")
	body := "version: 1\nskip_dirs: [node_modules, .venv, venv]\ndisable_dependency_dirs: [" + strings.Join(names, ", ") + "]\n"
	if err := os.WriteFile(f, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := markers.Load(f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// nodesOf lists the folders of the manifest as the folder rebuild sees them: the
// non-excluded ones with a file below, with the markers of their direct files and
// sub-folders.
func nodesOf(m *Manifest, set *markers.Set) []markers.Node {
	files := map[string][]string{}
	for _, f := range m.Files {
		if !f.Excluded {
			files[path.Dir(f.Path)] = append(files[path.Dir(f.Path)], path.Base(f.Path))
		}
	}
	subdirs := map[string][]string{}
	var nodes []markers.Node
	live := map[string]bool{}
	for _, d := range m.Dirs {
		if !d.Excluded && d.FileCount > 0 {
			live[d.Path] = true
			if d.Path != "" {
				subdirs[path.Dir(d.Path)] = append(subdirs[path.Dir(d.Path)], path.Base(d.Path))
			}
		}
	}
	for _, d := range m.Dirs {
		if !live[d.Path] {
			continue
		}
		var keys []string
		if !set.SkipPath(d.Path) {
			keys = markers.Keys(set.Evaluate(files[d.Path], subdirs[d.Path]))
		}
		nodes = append(nodes, markers.Node{Path: d.Path, Keys: keys})
	}
	return nodes
}

// The detection on the fixtures against the manifest, with the marker table as it
// was and as it is: 100 % of the projects found, no false positive, and what
// was a false positive before (the packages of a vendor tree, of bower_components)
// is gone.
func TestDependencyDirsOnTheFixtures(t *testing.T) {
	_, m := generate(t, 42)
	wantRoots := map[string]*ProjectLabel{}
	wantSubs := map[string]bool{}
	for _, d := range m.Dirs {
		switch {
		case d.Kind == KindProject && d.Project != nil && d.Project.MarkerDetectable:
			wantRoots[d.Path] = d.Project
		case d.Subproject != nil && m.Dir(d.InsideProject).Project.MarkerDetectable:
			wantSubs[d.Path] = true
		}
	}

	count := func(set *markers.Set) (roots, subs, falseRoots, falseSubs, missing int, det map[string]*markers.Detection) {
		det = set.DetectProjects(nodesOf(m, set))
		for p, d := range det {
			switch d.Role {
			case markers.RoleRoot:
				roots++
				if wantRoots[p] == nil {
					falseRoots++
				}
			case markers.RoleSubproject:
				subs++
				if !wantSubs[p] {
					falseSubs++
				}
			}
		}
		for p := range wantRoots {
			if det[p] == nil || det[p].Role != markers.RoleRoot {
				missing++
			}
		}
		for p := range wantSubs {
			if det[p] == nil || det[p].Role != markers.RoleSubproject {
				missing++
			}
		}
		return
	}
	bRoots, bSubs, bFalseRoots, bFalseSubs, bMissing, _ := count(withoutDependencyDirs(t))
	aRoots, aSubs, aFalseRoots, aFalseSubs, aMissing, det := count(markers.Default())
	t.Logf("before dependency directories: %d project roots, %d subprojects (%d roots and %d subprojects that are not projects, %d projects missed)",
		bRoots, bSubs, bFalseRoots, bFalseSubs, bMissing)
	t.Logf("after:                         %d project roots, %d subprojects (%d roots and %d subprojects that are not projects, %d projects missed)",
		aRoots, aSubs, aFalseRoots, aFalseSubs, aMissing)

	if aFalseRoots+aFalseSubs != 0 || aMissing != 0 || aRoots != len(wantRoots) || aSubs != len(wantSubs) {
		t.Errorf("detection: %d/%d roots, %d/%d subprojects, %d false, %d missed", aRoots, len(wantRoots), aSubs, len(wantSubs), aFalseRoots+aFalseSubs, aMissing)
	}
	if bFalseRoots+bFalseSubs < 7 {
		t.Errorf("the fixtures must make the old table wrong (%d false positives)", bFalseRoots+bFalseSubs)
	}

	// Every folder in a dependency directory, and only those, is flagged with the right name.
	flagged := map[string]string{}
	for p, d := range det {
		if d.DependencyDir != "" {
			flagged[p] = d.DependencyDir
		}
	}
	want := map[string]string{}
	for _, d := range m.Dirs {
		if d.DependencyDir != "" && !d.Excluded && d.FileCount > 0 {
			want[d.Path] = d.DependencyDir
		}
	}
	if len(want) < 15 {
		t.Fatalf("only %d dependency folders in the manifest", len(want))
	}
	var diff []string
	for p, n := range want {
		if flagged[p] != n {
			diff = append(diff, p+": "+flagged[p]+" want "+n)
		}
	}
	for p, n := range flagged {
		if want[p] == "" {
			diff = append(diff, p+": "+n+" want none")
		}
	}
	sort.Strings(diff)
	if len(diff) > 0 {
		t.Errorf("dependency directories differ from the manifest:\n  %s", strings.Join(diff, "\n  "))
	}

	// The orphan vendor/ and the names that are not dependency directories.
	if d := det["Projets/ancien-site-sans-composer"]; d == nil || d.Role != markers.RoleRoot || !d.NeedsReview || d.ReviewReason != markers.ReasonDependencyDirWithoutManifest ||
		d.Verdict.Type != "php" || d.Verdict.Confidence != markers.ConfidenceLow {
		t.Errorf("orphan vendor: %+v", d)
	}
	for _, p := range []string{"Documents/Voyages/packages", "Documents/Budget/deps", "Documents/Achats/Vendor", "Projets/site-vitrine/packages", "Projets/site-vitrine/packages/ui"} {
		if d := det[p]; d != nil && d.DependencyDir != "" {
			t.Errorf("%s is not a dependency directory: %+v", p, d)
		}
	}
	if d := det["Projets/lib-dotnet/packages"]; d == nil || d.DependencyDir != "packages" {
		t.Errorf("NuGet packages next to a solution: %+v", d)
	}
}
