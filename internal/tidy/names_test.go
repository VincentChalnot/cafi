package tidy

import "testing"

func TestSanitizeSegment(t *testing.T) {
	for in, want := range map[string]string{
		"Impôts":         "Impôts",
		"a/b":            "a b",
		"  trailing. ":   "trailing",
		"CON":            "_CON",
		"com1.txt":       "_com1.txt",
		"..":             "",
		"":               "",
		"tab\there":      "tab here",
		"what?<is>:this": "what is this",
		"e\u0301":        "\u00e9", // NFC
	} {
		if got := SanitizeSegment(in); got != want {
			t.Errorf("SanitizeSegment(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFoldKeyIdentifiesWhatAVolumeWouldMerge(t *testing.T) {
	if FoldKey("Impôts") != FoldKey("IMPÔTS") || FoldKey("e\u0301") != FoldKey("\u00e9") || FoldKey("Straße") != FoldKey("STRASSE") {
		t.Fatal("case and normalisation must not distinguish names")
	}
	if FoldKey("Impots") == FoldKey("Impôts") {
		t.Fatal("accents are not folded away: they are different names on disk")
	}
}

func TestValidateTarget(t *testing.T) {
	if got, err := ValidateTarget(" /Documents/Impôts/ "); err != nil || got != "Documents/Impôts" {
		t.Fatalf("%q %v", got, err)
	}
	for _, bad := range []string{"", "/", "a//b", "a/../b", "./a", "a\\b", "a/\x00b"} {
		if _, err := ValidateTarget(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
