package classify

import "testing"

func TestGenericNames(t *testing.T) {
	n, err := NewNamer([]string{"Chantier Perso"}, []string{`^zz.*$`})
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{"Nouveau dossier", "Nouveau dossier (2)", "Nouveau dossier 3", "New folder", "NOUVEAU DOSSIER", "tmp", "Temp", "Divers", "divers (2)",
		"Téléchargements", "Downloads", "Sans titre", "Sans titre 1", "Backup 2018", "Documents", "Bureau", "IMG_2041", "DSC01234", "7", "x",
		"3f2a9c1b7d4e5f60", "123e4567-e89b-12d3-a456-426614174000", "Copie de Photos", "essai2", "Chantier Perso", "zzz-scratch", "Autres", ""} {
		if !n.Generic(g) {
			t.Errorf("%q should be generic", g)
		}
	}
	for _, g := range []string{"Factures", "EDF", "2023", "2021-03", "Impôts", "Cours de maths L2", "Vacances Corse 2021", "Thèse de doctorat",
		"Recettes de cuisine", "api-factures", "Projets", "Créations", "Lettre de motivation", "Notes de réunion", "Santé", "Japon", "Maison", "Banque"} {
		if n.Generic(g) {
			t.Errorf("%q should be informative", g)
		}
	}
	segs := n.Segments("Factures/2023/EDF")
	if len(segs) != 3 || !segs[0].Informative || !segs[1].Informative || !segs[2].Informative {
		t.Errorf("segments: %+v", segs)
	}
	segs = n.Segments("Documents/Nouveau dossier (2)/tmp")
	if segs[0].Informative || segs[1].Informative || segs[2].Informative {
		t.Errorf("generic path: %+v", segs)
	}
	if n.Segments("") != nil {
		t.Error("the root has no segments")
	}
	if _, err := NewNamer(nil, []string{"("}); err == nil {
		t.Error("a bad pattern was accepted")
	}
	if Normalize("  Montage  Vidéo ") != "montage video" || Normalize("Écriture_Œuvre") != "ecriture oeuvre" && Normalize("Écriture_Œuvre") != "ecriture ouvre" {
		t.Errorf("normalize: %q", Normalize("Écriture_Œuvre"))
	}
}
