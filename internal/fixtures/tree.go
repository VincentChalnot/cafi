package fixtures

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"
)

func (b *builder) buildAll() {
	b.buildCodeProjects()
	b.buildCreativeProjects()
	b.buildDocuments()
	b.buildPhotos()
	b.buildDownloads()
	b.buildGenericAndMisc()
	b.buildExcluded()
}

func (b *builder) exclude(rel string) { b.dir(rel, DirLabel{Excluded: true}) }

// dependencyDir declares rel a dependency directory of the given name: the
// detection must see no project in it, and neither the classification nor the
// content indexation may take it for the user's work.
func (b *builder) dependencyDir(rel, name string) { b.depDirs[rel] = name }

// gitHeadOnly applies the instance's exclusion of git internals: of a .git
// directory only HEAD is indexed (the client stores files, not directories, so
// HEAD is what makes the .git marker visible); everything else is excluded.
func (b *builder) gitHeadOnly(gitDir string) {
	for p, f := range b.files {
		if strings.HasPrefix(p, gitDir+"/") && p != gitDir+"/HEAD" {
			f.Excluded = true
		}
	}
	b.exclude(gitDir + "/refs")
}

const (
	themeCode  = "Développement logiciel"
	themeVideo = "Montage vidéo"
)

var codeAliases = []string{"Programmation", "Code source", "Logiciel"}

func (b *builder) buildCodeProjects() {
	b.setWindow("Projets", day(2019, 3, 1), 4*365)
	b.mixed("Projets")

	b.project(projSpec{
		path: "Projets/api-factures", typ: "go", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"go.mod"},
		files:   []string{"main.go", "internal/billing/billing.go", "internal/billing/billing_test.go", "README.md", "Makefile"},
	})
	b.project(projSpec{
		path: "Projets/site-vitrine", typ: "node", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"package.json", ".git/"},
		files: []string{
			"pnpm-workspace.yaml", "README.md", ".git/HEAD", ".git/config", ".git/refs/heads/main",
			"node_modules/left-pad/package.json", "node_modules/left-pad/index.js",
		},
	})
	b.gitHeadOnly("Projets/site-vitrine/.git")
	b.exclude("Projets/site-vitrine/node_modules")
	// Nested projects: the topmost one wins, these are only noted.
	b.project(projSpec{
		path: "Projets/site-vitrine/packages/ui", typ: "node", category: CategoryCode,
		markers: []string{"package.json"}, files: []string{"src/Button.ts"},
	})
	b.project(projSpec{
		path: "Projets/site-vitrine/packages/api", typ: "go", category: CategoryCode,
		markers: []string{"go.mod"}, files: []string{"main.go"},
	})

	b.project(projSpec{
		path: "Projets/blog-perso", typ: "hugo", category: CategoryCode, theme: "Site web", aliases: []string{"Blog", "Développement web"},
		markers: []string{"hugo.toml"},
		files:   []string{"content/posts/premier-billet.md", "content/posts/voyage-japon.md", "layouts/index.html", "static/css/style.css"},
	})
	b.project(projSpec{
		path: "Projets/scraper-prix", typ: "python", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"pyproject.toml"},
		files:   []string{"src/scraper/__init__.py", "src/scraper/fetch.py", "tests/test_fetch.py", "src/scraper/__pycache__/fetch.cpython-311.pyc"},
	})
	b.exclude("Projets/scraper-prix/src/scraper/__pycache__")

	b.project(projSpec{
		path: "Projets/vieux-site-php", typ: "php", category: CategoryCode, theme: "Site web", aliases: []string{"Développement web", "Développement logiciel"},
		markers: []string{"composer.json"},
		files:   []string{"src/Controller.php", "public/index.php"},
	})
	b.project(projSpec{
		path: "Projets/outils-java", typ: "java", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"pom.xml"},
		files:   []string{"src/main/java/App.java", "src/test/java/AppTest.java"},
	})
	b.project(projSpec{
		path: "Projets/moteur-rust", typ: "rust", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"Cargo.toml"},
		files:   []string{"Cargo.lock", "src/main.rs", "src/engine.rs", "target/debug/moteur-rust.d"},
	})
	b.exclude("Projets/moteur-rust/target")
	b.project(projSpec{
		path: "Projets/lib-dotnet", typ: "dotnet", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"Lib.csproj"},
		files:   []string{"Class1.cs", "Lib.sln", "packages/repositories.config", "packages/Newtonsoft.Json.13.0.1/Newtonsoft.Json.13.0.1.nupkg"},
	})
	// packages/ next to a solution is NuGet's restore folder; the same name in the
	// node monorepo above (site-vitrine/packages/ui) holds its own projects.
	b.dependencyDir("Projets/lib-dotnet/packages", "packages")
	b.project(projSpec{
		path: "Projets/outil-ruby", typ: "ruby", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"Gemfile"},
		files:   []string{"lib/outil.rb", "bin/outil.rb"},
	})
	// Weak markers: low confidence, expected to go to review.
	b.project(projSpec{
		path: "Projets/scripts-utilitaires", typ: "make", category: CategoryCode, theme: "Scripts", aliases: []string{"Utilitaires", themeCode},
		markers: []string{"Makefile"}, conf: ConfidenceLow,
		files: []string{"sauvegarde.sh", "nettoyage.sh", "notes.txt"},
	})
	b.project(projSpec{
		path: "Projets/analyse-ventes", typ: "python-requirements", category: CategoryCode, theme: "Analyse de données", aliases: []string{"Data", "Science des données", themeCode},
		markers: []string{"requirements.txt"}, conf: ConfidenceLow,
		files: []string{"analyse.py", "nettoyage.py", "ventes-2021.csv"},
	})
	// A project no marker can detect.
	b.project(projSpec{
		path: "Projets/prototype-sans-marqueur", typ: "python", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		noMarker: true,
		files:    []string{"proto1.py", "proto2.py", "utils.py", "essai.py"},
	})
	// A monorepo: the topmost project (the git repository) wins, sub-projects
	// of three ecosystems are only noted.
	b.project(projSpec{
		path: "Projets/monorepo-entreprise", typ: "git", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{".git/"},
		files:   []string{".git/HEAD", ".git/config", "README.md", "docs/architecture.md"},
	})
	b.gitHeadOnly("Projets/monorepo-entreprise/.git")
	b.project(projSpec{
		path: "Projets/monorepo-entreprise/services/auth", typ: "go", category: CategoryCode,
		markers: []string{"go.mod"}, files: []string{"main.go", "token.go"},
	})
	b.project(projSpec{
		path: "Projets/monorepo-entreprise/services/web", typ: "node", category: CategoryCode,
		markers: []string{"package.json"}, files: []string{"src/index.js"},
	})
	b.project(projSpec{
		path: "Projets/monorepo-entreprise/tools/legacy", typ: "python", category: CategoryCode,
		markers: []string{"setup.py"}, files: []string{"legacy/__init__.py"},
	})
	// Dependency directories (D130): third-party code that is not the user's work.
	// A PHP application with a vendor/ of packages that each carry a composer.json:
	// they are neither roots nor subprojects.
	b.project(projSpec{
		path: "Projets/boutique-symfony", typ: "php", category: CategoryCode, theme: "Site web", aliases: []string{"Développement web", "Développement logiciel"},
		markers: []string{"composer.json"},
		files: []string{
			"README.md", "src/Controller/ShopController.php", "templates/home.html",
			"vendor/autoload.php", "vendor/composer/installed.json",
			"vendor/acme/mailer/composer.json", "vendor/acme/mailer/src/Mailer.php",
			"vendor/acme/router/composer.json", "vendor/acme/router/src/Router.php", "vendor/acme/router/tests/composer.json",
			"vendor/psr/log/composer.json", "vendor/psr/log/src/Logger.php",
		},
	})
	b.dependencyDir("Projets/boutique-symfony/vendor", "vendor")
	// A node project with bower_components: jquery's package.json is not a subproject.
	b.project(projSpec{
		path: "Projets/vitrine-bower", typ: "node", category: CategoryCode, theme: themeCode, aliases: codeAliases,
		markers: []string{"package.json"},
		files: []string{
			"index.html", "js/app.js",
			"bower_components/jquery/package.json", "bower_components/jquery/dist/jquery.js",
			"bower_components/bootstrap/package.json", "bower_components/bootstrap/dist/bootstrap.js",
		},
	})
	b.dependencyDir("Projets/vitrine-bower/bower_components", "bower_components")
	// An orphan vendor/: no manifest above it, so the folder is only a low-confidence
	// candidate, named by what is below (PHP packages) and flagged for review.
	b.project(projSpec{
		path: "Projets/ancien-site-sans-composer", typ: "php", category: CategoryCode, theme: "Site web", aliases: []string{"Développement web", "Développement logiciel"},
		markers: []string{"vendor/"}, conf: ConfidenceLow, reason: "dependency dir without manifest",
		files: []string{
			"web/index.php", "web/style.css",
			"vendor/autoload.php",
			"vendor/acme/forms/composer.json", "vendor/acme/forms/src/Form.php",
			"vendor/acme/orm/composer.json", "vendor/acme/orm/src/Orm.php",
		},
	})
	b.dependencyDir("Projets/ancien-site-sans-composer/vendor", "vendor")
	// Game engines and electronics.
	b.project(projSpec{
		path: "Projets/jeu-unity", typ: "unity", category: CategoryOther, theme: "Jeu vidéo", aliases: []string{"Développement de jeu", "Unity"},
		markers: []string{"ProjectSettings/ProjectVersion.txt"},
		files:   []string{"Assets/Scripts/Player.cs", "Assets/Textures/sol.png", "Packages/manifest.json"},
	})
	b.project(projSpec{
		path: "Projets/jeu-godot", typ: "godot", category: CategoryOther, theme: "Jeu vidéo", aliases: []string{"Développement de jeu", "Godot"},
		markers: []string{"project.godot"},
		files:   []string{"scenes/main.tscn", "scripts/player.gd", "icon.png"},
	})
	b.project(projSpec{
		path: "Projets/carte-kicad", typ: "kicad", category: CategoryOther, theme: "Électronique", aliases: []string{"Conception électronique", "KiCad"},
		markers: []string{"carte.kicad_pro"},
		files:   []string{"carte.kicad_sch", "carte.kicad_pcb"},
	})
}

func (b *builder) buildCreativeProjects() {
	b.setWindow("Créations", day(2020, 1, 1), 3*365)
	b.mixed("Créations")
	b.mixed("Créations/Montages")
	b.mixed("Créations/Musique")
	b.mixed("Créations/Photo")
	b.mixed("Créations/3D")

	vid := func(p, typ string, markers, files []string) {
		b.project(projSpec{path: p, typ: typ, category: CategoryCreative, theme: themeVideo, aliases: []string{"Vidéo", "Montage"}, markers: markers, files: files})
	}
	vid("Créations/Montages/Vacances Corse 2021", "premiere",
		[]string{"Vacances Corse 2021.prproj"},
		[]string{"Footage/clip001.mp4", "Footage/clip002.mp4", "Footage/clip003.mp4", "Audio/ambiance.wav", "Exports/final.mp4"})
	vid("Créations/Montages/Court-métrage", "davinci",
		[]string{"court-metrage.drp"},
		[]string{"media/plan01.mkv", "media/plan02.mkv", "media/musique.mp3", "notes-tournage.md"})
	vid("Créations/Montages/Clip Kdenlive", "kdenlive",
		[]string{"clip.kdenlive"},
		[]string{"rushes/a.mp4", "rushes/b.mp4"})

	b.project(projSpec{
		path: "Créations/3D/Scène cuisine", typ: "blender", category: CategoryCreative, theme: "Modélisation 3D", aliases: []string{"Blender", "3D"},
		markers: []string{"cuisine.blend"},
		files:   []string{"textures/bois.png", "textures/carrelage.png", "renders/final.jpg", "renders/clay.jpg"},
	})
	b.project(projSpec{
		path: "Créations/Photo/Catalogue Lightroom 2022", typ: "lightroom", category: CategoryCreative, theme: "Photographie", aliases: []string{"Retouche photo", "Lightroom"},
		markers: []string{"Catalogue 2022.lrcat"},
		files:   []string{"Catalogue 2022 Previews.lrdata/index.txt", "Catalogue 2022 Smart Previews.lrdata/index.txt", "Catalogue 2022.lrcat-journal"},
	})
	mus := func(p, typ string, markers, files []string) {
		b.project(projSpec{path: p, typ: typ, category: CategoryCreative, theme: "Musique", aliases: []string{"Production musicale", "Audio"}, markers: markers, files: files})
	}
	mus("Créations/Musique/Maquette album", "ableton", []string{"Album.als"}, []string{"Samples/kick.wav", "Samples/snare.wav", "Recorded/take1.wav", "Recorded/take2.wav"})
	mus("Créations/Musique/Démo Reaper", "reaper", []string{"demo.rpp"}, []string{"Media/guitare.wav", "Media/voix.wav"})
	mus("Créations/Musique/Beat FL", "flstudio", []string{"beat.flp"}, []string{"Samples/hat.wav"})

	// LaTeX: .tex together with .bib.
	b.setWindow("Documents/Thèse de doctorat", day(2021, 9, 1), 500)
	b.project(projSpec{
		path: "Documents/Thèse de doctorat", typ: "latex", category: CategoryCreative, theme: "Rédaction académique", aliases: []string{"Thèse", "LaTeX", "Rédaction scientifique"},
		markers: []string{"main.tex", "refs.bib"},
		files:   []string{"chapters/intro.tex", "chapters/methodes.tex", "chapters/conclusion.tex", "figures/schema.png"},
	})

	// Obsidian vault.
	b.mixed("Notes")
	b.project(projSpec{
		path: "Notes/Coffre Obsidian", typ: "obsidian", category: CategoryOther, theme: "Notes personnelles", aliases: []string{"Prise de notes", "Journal"},
		markers: []string{".obsidian/"},
		files: []string{
			".obsidian/app.json", ".obsidian/workspace.json",
			"Journal/2023-01-02.md", "Journal/2023-01-03.md", "Journal/2023-01-09.md",
			"Idées.md", "Lectures.md", "Modèles/quotidien.md",
		},
	})
	b.text("Notes/todo.txt", "- appeler le garage\n- renouveler passeport\n- acheter piles\n")
}

func (b *builder) pdf(rel string, scan bool, pages ...[]string) *FileLabel {
	var data []byte
	if scan {
		for i := range pages {
			pages[i] = wrapScan(pages[i])
		}
		data = scanPDF(pages)
	} else {
		data = textPDF(pages)
	}
	l := b.put(rel, data)
	var flat []string
	for _, p := range pages {
		flat = append(flat, p...)
	}
	l.PDF = &PDFLabel{Pages: len(pages), TextLayer: !scan, ExpectedWords: expectedWords(flat, scan)}
	return l
}

// expectedWords picks up to six distinctive lowercase words from lines.
func expectedWords(ls []string, ascii bool) []string {
	seen := map[string]bool{}
	var out []string
	for _, l := range ls {
		if ascii {
			l = asciiUpper(l)
		}
		for _, w := range strings.FieldsFunc(strings.ToLower(l), func(r rune) bool { return !unicode.IsLetter(r) }) {
			if len([]rune(w)) >= 6 && !seen[w] {
				seen[w] = true
				out = append(out, w)
				if len(out) == 6 {
					return out
				}
			}
		}
	}
	return out
}

var frMonths = []string{"janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre", "décembre"}

func (b *builder) invoice(rel string, year, month int) *FileLabel {
	r := b.rng("invoice:" + rel)
	return b.pdf(rel, false, []string{
		"FACTURE D'ÉLECTRICITÉ EDF",
		fmt.Sprintf("Numéro de facture : %d-%04d-%04d", year, r.IntN(10000), r.IntN(10000)),
		fmt.Sprintf("Période de consommation : %s %d", frMonths[month-1], year),
		fmt.Sprintf("Consommation : %d kWh", 250+r.IntN(300)),
		fmt.Sprintf("Montant TTC à payer : %d,%02d €", 60+r.IntN(80), r.IntN(100)),
		"Mode de paiement : prélèvement automatique",
		"Offre : Tarif Bleu, puissance souscrite 6 kVA",
	})
}

func (b *builder) buildDocuments() {
	b.setWindow("Documents", day(2019, 1, 1), 5*365)
	b.mixed("Documents")

	// Electricity invoices: a block with year sub-folders.
	theme := "Factures d'énergie"
	al := []string{"Factures", "Électricité", "Factures d'électricité"}
	b.block("Documents/Factures EDF", theme, al...)
	for _, year := range []int{2020, 2021} {
		dir := fmt.Sprintf("Documents/Factures EDF/%d", year)
		b.setWindow(dir, day(year, 1, 1), 365)
		b.block(dir, theme, al...)
		for _, m := range []int{2, 5, 8, 11} {
			b.invoice(fmt.Sprintf("%s/facture-edf-%d-%02d.pdf", dir, year, m), year, m)
		}
	}

	// Thematic folders that carry the name of a dependency directory (D130): they
	// hold documents and no project, so they must not be taken for one.
	b.block("Documents/Voyages", "Voyages", "Séjours", "Voyages et vacances")
	b.setWindow("Documents/Voyages", day(2022, 6, 1), 90)
	b.block("Documents/Voyages/packages", "Voyages", "Séjours", "Voyages et vacances")
	b.pdf("Documents/Voyages/packages/offre-sejour-crete.pdf", false,
		[]string{"OFFRE SÉJOUR TOUT COMPRIS", "Package une semaine en Crète : vol, hôtel, petits déjeuners", "Prix par personne : 890 €"})
	b.pdf("Documents/Voyages/packages/offre-circuit-japon.pdf", false,
		[]string{"OFFRE CIRCUIT JAPON", "Package quinze jours : Tokyo, Kyoto, Osaka", "Prix par personne : 3190 €"})
	b.block("Documents/Budget", "Budget", "Finances personnelles", "Budget familial")
	b.setWindow("Documents/Budget", day(2022, 1, 1), 300)
	b.block("Documents/Budget/deps", "Budget", "Finances personnelles", "Budget familial")
	b.pdf("Documents/Budget/deps/depenses-2022.pdf", false,
		[]string{"RELEVÉ DES DÉPENSES 2022", "Logement : 8640 €", "Alimentation : 5200 €", "Loisirs : 1800 €"})
	b.text("Documents/Budget/deps/notes-depenses.md", "# Dépenses\n\nÀ réduire en 2023 : abonnements et restaurants.\n")
	b.block("Documents/Achats", "Achats", "Commandes", "Achats et commandes")
	b.setWindow("Documents/Achats", day(2021, 3, 1), 200)
	b.block("Documents/Achats/Vendor", "Achats", "Commandes", "Achats et commandes")
	b.pdf("Documents/Achats/Vendor/commande-lave-vaisselle.pdf", false,
		[]string{"BON DE COMMANDE", "Fournisseur : Électro Plus", "Lave-vaisselle 60 cm : 449 €"})
	b.pdf("Documents/Achats/Vendor/commande-aspirateur.pdf", false,
		[]string{"BON DE COMMANDE", "Fournisseur : Électro Plus", "Aspirateur sans sac : 189 €"})

	// Taxes: text-layer PDFs and scans.
	b.block("Documents/Impôts", "Impôts", "Fiscalité", "Impôts sur le revenu")
	for _, year := range []int{2021, 2022} {
		dir := fmt.Sprintf("Documents/Impôts/%d", year)
		b.setWindow(dir, day(year+1, 4, 1), 60)
		b.block(dir, "Impôts", "Fiscalité", "Impôts sur le revenu")
		r := b.rng(dir)
		b.pdf(dir+fmt.Sprintf("/avis-imposition-%d.pdf", year), false, []string{
			fmt.Sprintf("AVIS D'IMPÔT %d SUR LES REVENUS %d", year+1, year),
			"Direction générale des finances publiques",
			fmt.Sprintf("Revenu fiscal de référence : %d €", 30000+r.IntN(20000)),
			fmt.Sprintf("Montant de l'impôt sur le revenu : %d €", 2000+r.IntN(3000)),
			"Numéro fiscal : 12 34 567 890 123",
		})
	}
	b.pdf("Documents/Impôts/2022/declaration-revenus-2022-scan.pdf", true, []string{
		"DECLARATION DES REVENUS 2022",
		"Salaires et traitements : 41 250 EUR",
		"Revenus fonciers : neant",
		"Declarant : Vincent Exemple",
	})
	b.pdf("Documents/Impôts/2022/justificatif-dons-scan.pdf", true, []string{
		"RECU AU TITRE DES DONS",
		"Association : Les restaurants du coeur",
		"Montant du don : 150 EUR",
		"Date du versement : 14 decembre 2022",
	})

	// Recipes: a block without any marker.
	cook := "Cuisine"
	cal := []string{"Recettes", "Cuisine et recettes", "Recettes de cuisine"}
	b.block("Documents/Recettes de cuisine", cook, cal...)
	b.setWindow("Documents/Recettes de cuisine", day(2020, 3, 1), 800)
	rec := map[string]string{
		"tarte-aux-pommes.md":  "# Tarte aux pommes\n\nIngrédients : 6 pommes, 1 pâte brisée, 80 g de sucre, cannelle.\nCuisson : 35 minutes à 180 °C.\n",
		"gratin-dauphinois.md": "# Gratin dauphinois\n\nIngrédients : 1 kg de pommes de terre, 50 cl de crème, ail, muscade.\nCuisson : 1 heure à 160 °C.\n",
		"ratatouille.txt":      "Ratatouille\nAubergines, courgettes, poivrons, tomates, oignons.\nMijoter 45 minutes à feu doux.\n",
		"soupe-de-potiron.txt": "Soupe de potiron\nPotiron, oignon, bouillon, crème fraîche.\nMixer après 30 minutes de cuisson.\n",
		"pate-a-crepes.md":     "# Pâte à crêpes\n\nFarine, oeufs, lait, beurre fondu, sucre.\nRepos : 1 heure.\n",
	}
	for _, n := range sortedKeys(rec) {
		b.text("Documents/Recettes de cuisine/"+n, rec[n])
	}
	b.distinct("Documents/Recettes de cuisine/tarte.jpg", "recette-tarte")
	b.distinct("Documents/Recettes de cuisine/gratin.jpg", "recette-gratin")
	// A "docx" that is really plain text.
	misleading(b.text("Documents/Recettes de cuisine/gateau-yaourt.docx",
		"Gâteau au yaourt\n1 pot de yaourt, 2 pots de sucre, 3 pots de farine, 3 oeufs, 1/2 pot d'huile.\n"), "text")

	// Maths course: text PDFs, a scan, notes.
	maths := "Études de mathématiques"
	mal := []string{"Mathématiques", "Cours de mathématiques", "Études supérieures"}
	b.block("Documents/Cours de maths L2", maths, mal...)
	b.setWindow("Documents/Cours de maths L2", day(2019, 9, 1), 240)
	b.pdf("Documents/Cours de maths L2/algebre-lineaire.pdf", false,
		[]string{"ALGÈBRE LINÉAIRE - CHAPITRE 1", "Espaces vectoriels et applications linéaires", "Définition : une famille libre est une famille de vecteurs indépendants."},
		[]string{"Théorème du rang", "Soit f une application linéaire de E dans F, alors dim E = dim ker f + dim im f."},
		[]string{"Exercices", "Déterminer le noyau et l'image de la matrice A."})
	b.pdf("Documents/Cours de maths L2/analyse-chap1.pdf", false,
		[]string{"ANALYSE RÉELLE - SUITES ET SÉRIES", "Critère de convergence de Cauchy", "Toute suite de Cauchy converge dans les réels."})
	b.pdf("Documents/Cours de maths L2/td3-scan.pdf", true,
		[]string{"TRAVAUX DIRIGES NUMERO 3", "Exercice 1 : etudier la convergence de la serie", "Exercice 2 : calculer l'integrale generalisee"})
	b.text("Documents/Cours de maths L2/notes.md", "# Notes de cours\n\nRévisions pour le partiel de décembre : algèbre linéaire, suites, séries.\n")

	// Generic name, but a coherent content: housing papers.
	b.dir("Documents/Nouveau dossier", DirLabel{Kind: KindThematicBlock, Theme: "Logement", ThemeAliases: []string{"Location", "Bail et loyers", "Location d'appartement"}, GenericName: true})
	b.setWindow("Documents/Nouveau dossier", day(2020, 1, 1), 120)
	b.pdf("Documents/Nouveau dossier/bail-2020.pdf", false,
		[]string{"CONTRAT DE LOCATION", "Bail d'habitation meublé - durée de un an", "Loyer mensuel hors charges : 720 €", "Dépôt de garantie : 720 €"})
	for _, m := range []int{1, 2, 3} {
		b.pdf(fmt.Sprintf("Documents/Nouveau dossier/quittance-2020-%02d.pdf", m), false,
			[]string{"QUITTANCE DE LOYER", fmt.Sprintf("Période : %s 2020", frMonths[m-1]), "Loyer : 720 €", "Charges : 60 €", "Reçu de Madame Dupont, bailleur"})
	}
	b.pdf("Documents/Nouveau dossier/etat-des-lieux-scan.pdf", true,
		[]string{"ETAT DES LIEUX D'ENTREE", "Logement : appartement 3 pieces", "Salon : parquet en bon etat", "Cuisine : plan de travail raye"})

	// Health: scans plus a text statement.
	b.block("Documents/Santé", "Santé", "Médical", "Documents médicaux")
	b.setWindow("Documents/Santé", day(2021, 2, 1), 600)
	b.pdf("Documents/Santé/ordonnance-1-scan.pdf", true, []string{"ORDONNANCE MEDICALE", "Docteur Martin, medecin generaliste", "Paracetamol 1000 mg, 3 fois par jour"})
	b.pdf("Documents/Santé/ordonnance-2-scan.pdf", true, []string{"ORDONNANCE MEDICALE", "Docteur Martin, medecin generaliste", "Amoxicilline 500 mg pendant 7 jours"})
	b.pdf("Documents/Santé/remboursement-mutuelle.pdf", false,
		[]string{"DÉCOMPTE DE REMBOURSEMENT MUTUELLE", "Consultation généraliste : 25 €", "Remboursement sécurité sociale : 16,50 €", "Remboursement mutuelle : 8,50 €"})

	// A job application: a lone .tex without .bib or .cls is NOT a project.
	b.block("Documents/Lettre de motivation", "Recherche d'emploi", "Candidature", "Emploi")
	b.setWindow("Documents/Lettre de motivation", day(2022, 5, 1), 30)
	b.text("Documents/Lettre de motivation/lettre.tex", "\\documentclass{letter}\n\\begin{document}\n\\begin{letter}{Madame, Monsieur}\nJe vous écris pour candidater au poste de développeur.\n\\end{letter}\n\\end{document}\n")
	b.pdf("Documents/Lettre de motivation/lettre.pdf", false,
		[]string{"LETTRE DE MOTIVATION", "Madame, Monsieur,", "Je vous écris pour candidater au poste de développeur logiciel."})
	b.pdf("Documents/Lettre de motivation/cv-2022.pdf", false,
		[]string{"CURRICULUM VITAE", "Développeur logiciel - sept années d'expérience", "Langages : Go, PHP, TypeScript"})
}

func (b *builder) buildPhotos() {
	b.setWindow("Photos", day(2019, 1, 1), 3*365)
	b.dir("Photos", DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: []string{"Photographies", "Photos de famille"}, Protected: true})
	pal := []string{"Photographies", "Photos de famille"}
	b.dir("Photos/2019", DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: pal, Protected: true})
	b.dir("Photos/2020", DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: pal, Protected: true})
	b.dir("Photos/2021", DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: pal, Protected: true})

	b.dir("Photos/2019/Japon", DirLabel{Kind: KindThematicBlock, Theme: "Voyage au Japon", ThemeAliases: []string{"Voyages", "Japon", "Vacances"}, Protected: true})
	b.setWindow("Photos/2019/Japon", day(2019, 10, 5), 12)
	b.text("Photos/2019/Japon/itineraire.txt", "Tokyo, Kyoto, Osaka, Nara.\nVol aller le 5 octobre, retour le 17 octobre.\n")
	p := b.newPhoto("japon-torii")
	p.original("Photos/2019/Japon/IMG_0101.jpg")
	p.variant("Photos/2019/Japon/IMG_0101-edit.jpg", VariantBright)
	b.distinct("Photos/2019/Japon/IMG_0102.jpg", "japon-temple")
	b.distinct("Photos/2019/Japon/IMG_0103.jpg", "japon-rue")
	p = b.newPhoto("japon-shinkansen")
	p.original("Photos/2019/Japon/IMG_0104.jpg")
	p.variant("Photos/2019/Japon/IMG_0104_small.jpg", VariantSmall)

	b.dir("Photos/2020/Corse", DirLabel{Kind: KindThematicBlock, Theme: "Voyage en Corse", ThemeAliases: []string{"Voyages", "Corse", "Vacances"}, Protected: true})
	b.setWindow("Photos/2020/Corse", day(2020, 8, 8), 10)
	corse := b.newPhoto("corse-calanque")
	corse.original("Photos/2020/Corse/IMG_2041.jpg")
	corse.variant("Photos/2020/Corse/IMG_2041_small.jpg", VariantSmall)
	corse.variant("Photos/2020/Corse/IMG_2041.png", VariantPNG)
	b.distinct("Photos/2020/Corse/IMG_2042.jpg", "corse-plage")
	p = b.newPhoto("corse-maquis")
	p.original("Photos/2020/Corse/IMG_2043.jpg")
	p.variant("Photos/2020/Corse/IMG_2043-q35.jpg", VariantRecompressed)
	b.corsePhoto = corse

	b.dir("Photos/2021/Anniversaire Léa", DirLabel{Kind: KindThematicBlock, Theme: "Fête de famille", ThemeAliases: []string{"Anniversaire", "Fêtes", "Photos de famille"}, Protected: true})
	b.setWindow("Photos/2021/Anniversaire Léa", day(2021, 6, 12), 2)
	for i, id := range []string{"anniv-gateau", "anniv-bougies", "anniv-groupe"} {
		b.distinct(fmt.Sprintf("Photos/2021/Anniversaire Léa/IMG_%04d.jpg", 3010+i), id)
	}
}

func (b *builder) buildDownloads() {
	dl := "Téléchargements"
	b.setWindow(dl, day(2022, 1, 1), 900)
	b.dir(dl, DirLabel{Kind: KindMixed, GenericName: true})
	later := func(y int, m time.Month, d int) time.Time { return day(y, m, d) }

	b.put(dl+"/setup-vlc-3.0.18-win64.exe", b.fakeBinary("vlc", hdrPE, 20000))
	b.put(dl+"/installer_v2.msi", b.fakeBinary("msi", []byte("\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1"), 12000))
	b.put(dl+"/tutoriel-docker.mp4", b.fakeBinary("tuto", hdrMP4, 30000))
	b.put(dl+"/track01.mp3", b.fakeBinary("track01", hdrMP3, 15000))
	b.put(dl+"/export-comptes.zip", zipOf([2]string{"comptes-2022.csv", "date;libelle;montant\n2022-01-03;LOYER;-780,00\n"}, [2]string{"comptes-2023.csv", "date;libelle;montant\n2023-01-03;LOYER;-780,00\n"}))
	b.text(dl+"/data.csv", "id;nom;valeur\n1;alpha;10\n2;beta;20\n3;gamma;30\n")
	b.text(dl+"/Nouveau document texte.txt", "à faire : rappeler le plombier\n")
	b.put(dl+"/cv-2019-final-v2-FINAL.odt", zipOf([2]string{"mimetype", "application/vnd.oasis.opendocument.text"}, [2]string{"content.xml", "<office:document-content>Curriculum vitae</office:document-content>"}))

	// Exact copies of files kept elsewhere.
	b.copyFile("Documents/Factures EDF/2021/facture-edf-2021-02.pdf", dl+"/facture-edf-2021-02(1).pdf", later(2022, 3, 3))
	b.copyFile("Documents/Impôts/2022/avis-imposition-2022.pdf", dl+"/Document (1).pdf", later(2023, 5, 20))
	b.copyFile("Photos/2020/Corse/IMG_2041.jpg", dl+"/IMG_2041.jpg", later(2020, 8, 20))
	// A messaging-app resize of the same picture: a near duplicate.
	b.corsePhoto.variant(dl+"/IMG-20200814-WA0003.jpg", VariantMessaging)
	// Unrelated pictures.
	b.distinct(dl+"/wallpaper-montagne.jpg", "dl-wallpaper")
	b.distinct(dl+"/meme.jpg", "dl-meme")

	// Scans without text layer.
	b.pdf(dl+"/scan0001.pdf", true, []string{"FACTURE PLOMBERIE DUBOIS", "Remplacement du robinet de cuisine", "Total a payer : 185 EUR"})
	b.pdf(dl+"/scan0002.pdf", true, []string{"ATTESTATION D'ASSURANCE HABITATION", "Contrat numero 7781234", "Valable du 1 janvier au 31 decembre 2023"})

	// Misleading extensions.
	misleading(b.put(dl+"/rapport-final.pdf", encodePNG(b.renderScene("dl-fake-pdf", 200, 150))), "png").ImageID = "dl-fake-pdf"
	misleading(b.text(dl+"/vacances.jpg", "Ceci n'est pas une photo.\nListe de choses à emporter : crème solaire, chapeau, livre.\n"), "text")
	notes := b.pdf(dl+"/notes-reunion.txt", false, []string{"COMPTE RENDU DE RÉUNION", "Présents : Alice, Bruno, Chloé", "Décision : reporter la livraison au mois prochain"})
	misleading(notes, "pdf")
	misleading(b.text(dl+"/lettre.docx", "Madame, Monsieur,\nJe souhaite résilier mon abonnement internet.\n"), "text")
	misleading(b.put(dl+"/archive-photos.zip", gzipOf("photos du week-end\n")), "gzip")
}

func (b *builder) buildGenericAndMisc() {
	// Generic top-level names holding coherent content.
	b.dir("Nouveau dossier (2)", DirLabel{Kind: KindThematicBlock, Theme: "Photos de chats", ThemeAliases: []string{"Animaux", "Chats", "Animaux de compagnie"}, GenericName: true})
	b.setWindow("Nouveau dossier (2)", day(2022, 2, 1), 40)
	for i, id := range []string{"chat-canape", "chat-fenetre", "chat-jardin"} {
		b.distinct(fmt.Sprintf("Nouveau dossier (2)/chat%d.jpg", i+1), id)
	}

	// A folder that is a stale duplicate of another one.
	b.dir("Backup 2018", DirLabel{Kind: KindThematicBlock, Theme: "Cuisine", ThemeAliases: []string{"Recettes", "Cuisine et recettes", "Recettes de cuisine"}, GenericName: true})
	b.setWindow("Backup 2018", day(2023, 1, 1), 5)
	for _, f := range []string{"tarte-aux-pommes.md", "gratin-dauphinois.md", "ratatouille.txt", "tarte.jpg"} {
		b.copyFile("Documents/Recettes de cuisine/"+f, "Backup 2018/"+f)
	}

	// Scratch space.
	b.dir("tmp", DirLabel{Kind: KindMixed, GenericName: true})
	b.setWindow("tmp", day(2023, 6, 1), 20)
	b.text("tmp/untitled.txt", "test test test\n")
	b.text("tmp/test.csv", "a,b,c\n1,2,3\n")
	b.put("tmp/a.out", b.fakeBinary("aout", []byte("\x7fELF\x02\x01\x01\x00"), 4000))
	b.text("tmp/~$rapport.docx", "\x00\x00\x00lock\n")
	b.put("tmp/capture.png", encodePNG(b.renderScene("tmp-capture", 320, 200))).ImageID = "tmp-capture"

	b.dir("Divers", DirLabel{Kind: KindMixed, GenericName: true})
	b.setWindow("Divers", day(2019, 1, 1), 5*365)
	b.text("Divers/idee-appli.md", "# Idée d'application\n\nUne application pour suivre ses abonnements.\n")
	b.text("Divers/mot-de-passe-wifi.txt", "réseau : maison-5G\nclé : voir le routeur\n")
	b.pdf("Divers/notice-lave-linge.pdf", false, []string{"NOTICE D'UTILISATION LAVE-LINGE", "Programmes : coton, synthétique, laine, rapide", "Capacité de charge : 8 kg"})
	b.distinct("Divers/IMG_9001.jpg", "divers-9001")

	b.dir("Sans titre", DirLabel{Kind: KindMixed, GenericName: true})
	b.setWindow("Sans titre", day(2021, 11, 1), 10)
	b.text("Sans titre/Sans titre.txt", "")
	b.text("Sans titre/Sans titre 2.txt", "brouillon\n")
}

func (b *builder) buildExcluded() {
	b.exclude("@eaDir")
	b.put("@eaDir/SYNOFILE_THUMB_M.jpg", encodeJPEG(b.renderScene("eadir-root", 160, 120), 70))
	b.exclude("#recycle")
	b.text("#recycle/ancien-fichier.txt", "supprimé il y a longtemps\n")
	b.exclude("Documents/@eaDir")
	b.put("Documents/@eaDir/thumb.jpg", encodeJPEG(b.renderScene("eadir-docs", 160, 120), 70))
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
