package fixtures

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"time"
)

// The bulk of the medium and large profiles: the same kinds of material as the
// historical tree (docs/fixtures.md), many times over, to stress navigation,
// pagination, duplicate review and classification. Everything is a pure
// function of the seed and of the profile's bulkScale, every directory is
// labelled, and the copies it makes are exact (Blake3 groups) or near (image
// families) so the manifest stays an oracle.

func capitalize(s string) string {
	rs := []rune(s)
	return strings.ToUpper(string(rs[:1])) + string(rs[1:])
}

func pick[T any](r *rand.Rand, xs []T) T { return xs[r.IntN(len(xs))] }

var (
	places = []string{"Lisbonne", "Porto", "Rome", "Naples", "Barcelone", "Séville", "Prague", "Vienne", "Budapest", "Édimbourg",
		"Dublin", "Reykjavik", "Marrakech", "Istanbul", "Athènes", "Copenhague", "Oslo", "Cracovie", "Berlin", "Amsterdam",
		"Bruges", "Madère", "Sicile", "Crète", "Bretagne", "Alsace", "Provence", "Auvergne", "Pyrénées", "Annecy", "La Rochelle", "Chamonix"}
	firstNames = []string{"Léa", "Hugo", "Chloé", "Louis", "Inès", "Jules", "Manon", "Théo", "Zoé", "Lucas", "Camille", "Nathan", "Élise", "Mathis", "Anaïs", "Noé"}
	nouns      = []string{"atlas", "balise", "cadran", "dune", "écluse", "falaise", "gabarit", "horizon", "iris", "jalon", "kiosque", "lagune",
		"mosaïque", "nacelle", "orchidée", "phare", "quartz", "rivage", "sentier", "tamis", "urne", "vigie", "zénith"}
	adjectives = []string{"agile", "brut", "calme", "dense", "épuré", "fluide", "grand", "humble", "ivre", "joyeux", "lent", "modeste", "nu", "ouvert", "petit", "rapide", "simple"}
	words      = []string{"rapport", "facture", "devis", "contrat", "notes", "budget", "planning", "lettre", "projet", "compte-rendu", "attestation", "relevé", "commande", "reçu"}
)

type eventKind struct {
	folder  func(r *rand.Rand, year int) string
	theme   func(folder string) string
	aliases []string
}

var eventKinds = []eventKind{
	{folder: func(r *rand.Rand, _ int) string { return "Voyage " + pick(r, places) },
		theme: func(f string) string { return "Voyage à " + strings.TrimPrefix(f, "Voyage ") }, aliases: []string{"Voyages", "Vacances"}},
	{folder: func(r *rand.Rand, _ int) string { return "Week-end " + pick(r, places) },
		theme: func(f string) string { return "Week-end à " + strings.TrimPrefix(f, "Week-end ") }, aliases: []string{"Voyages", "Week-ends", "Vacances"}},
	{folder: func(r *rand.Rand, _ int) string { return "Randonnée " + pick(r, places) },
		theme: func(string) string { return "Randonnées" }, aliases: []string{"Montagne", "Sorties", "Marche"}},
	{folder: func(r *rand.Rand, _ int) string { return "Anniversaire " + pick(r, firstNames) },
		theme: func(string) string { return "Fête de famille" }, aliases: []string{"Anniversaire", "Fêtes", "Photos de famille"}},
	{folder: func(_ *rand.Rand, y int) string { return fmt.Sprintf("Noël %d", y) },
		theme: func(string) string { return "Fête de famille" }, aliases: []string{"Noël", "Fêtes", "Photos de famille"}},
	{folder: func(r *rand.Rand, _ int) string {
		return "Mariage " + pick(r, firstNames) + " et " + pick(r, firstNames)
	},
		theme: func(string) string { return "Mariage" }, aliases: []string{"Cérémonie", "Fêtes", "Photos de famille"}},
}

func (b *builder) buildBulk(s bulkScale) {
	b.buildBulkPhotos(s)
	b.buildBulkPapers(s)
	b.buildBulkProjects(s)
	b.buildBulkDumps(s)
	b.buildBulkClients(s)
	b.buildBulkDeep(s)
	b.buildBulkOddNames()
	b.buildBulkArchives(s)
}

// copyOf writes an exact copy of data derived from src (its image and document
// labels carry over, like copyFile).
func (b *builder) copyOf(dst string, src *FileLabel, data []byte, at time.Time) *FileLabel {
	l := b.put(dst, data, at)
	l.ImageID, l.Variant, l.PDF = src.ImageID, "exact copy", src.PDF
	l.MisleadingExtension, l.TrueType = src.MisleadingExtension, src.TrueType
	return l
}

// inYear returns a date of the year, derived from r.
func inYear(r *rand.Rand, year int) time.Time {
	return day(year, time.Month(1+r.IntN(12)), 1+r.IntN(27)).Add(time.Duration(r.IntN(8*3600)) * time.Second)
}

// outFile is a file produced by a worker, written by the builder's goroutine.
type outFile struct {
	rel              string
	data             []byte
	at               time.Time
	imageID, variant string
}

// emit writes the files of a worker and labels the pictures among them.
func (b *builder) emit(files []outFile) {
	for _, f := range files {
		l := b.put(f.rel, f.data, f.at)
		l.ImageID, l.Variant = f.imageID, f.variant
	}
}

// parallel runs work for 0..n-1 on every CPU and calls emit with the results
// in index order, so the output does not depend on scheduling. work must not
// touch the builder's maps.
func parallel[T any](n int, work func(i int) T, emit func(i int, v T)) {
	workers := runtime.GOMAXPROCS(0)
	type res struct {
		i int
		v T
	}
	jobs := make(chan int)
	results := make(chan res, 2*workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				results <- res{i, work(i)}
			}
		}()
	}
	go func() {
		for i := range n {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
		close(results)
	}()
	pending := map[int]T{}
	next := 0
	for r := range results {
		pending[r.i] = r.v
		for {
			v, ok := pending[next]
			if !ok {
				break
			}
			emit(next, v)
			delete(pending, next)
			next++
		}
	}
}

// buildBulkPhotos adds years of events to the protected photo library: each
// event a folder of pictures, a share of them with edited or resized variants
// beside them (near duplicates), a smaller share copied to the messaging
// folder (exact and near).
func (b *builder) buildBulkPhotos(s bulkScale) {
	pal := []string{"Photographies", "Photos de famille"}
	shared := "Téléchargements/Reçues par messagerie"
	b.dir(shared, DirLabel{Kind: KindMixed})
	// The historical tree owns 2019-2021: the bulk years go around them.
	years := []int{2018, 2022, 2017, 2023, 2016, 2024, 2015, 2014, 2013, 2012, 2011, 2010, 2009, 2008}[:s.photoYears]
	type event struct {
		dir          string
		start        time.Time
		first, count int // index of its first picture among all, and how many
	}
	var events []event
	total := 0
	for _, year := range years {
		ydir := fmt.Sprintf("Photos/%d", year)
		b.dir(ydir, DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: pal, Protected: true})
		used := map[string]bool{}
		for e := range s.eventsPerYear {
			r := b.rng(fmt.Sprintf("event:%d:%d", year, e))
			k := eventKinds[r.IntN(len(eventKinds))]
			name := k.folder(r, year)
			if used[name] {
				name = fmt.Sprintf("%s (%d)", name, e+1)
			}
			used[name] = true
			dir := ydir + "/" + name
			b.dir(dir, DirLabel{Kind: KindThematicBlock, Theme: k.theme(strings.SplitN(name, " (", 2)[0]), ThemeAliases: k.aliases, Protected: true})
			count := s.photosPerEvent/2 + r.IntN(s.photosPerEvent)
			events = append(events, event{dir, inYear(r, year), total, count})
			total += count
		}
	}
	variants := []string{VariantSmall, VariantRecompressed, VariantBright, VariantPNG, VariantMessaging}
	// Photos are drawn, encoded and decoded in parallel: this is nearly all of the generation time.
	owner := func(g int) (event, int) { // the event of picture g, and its index in it
		lo, hi := 0, len(events)-1
		for lo < hi {
			m := (lo + hi + 1) / 2
			if events[m].first <= g {
				lo = m
			} else {
				hi = m - 1
			}
		}
		return events[lo], g - events[lo].first
	}
	parallel(total, func(g int) []outFile {
		ev, i := owner(g)
		r := b.rng(fmt.Sprintf("photo:%s:%d", ev.dir, i))
		id := fmt.Sprintf("bulk-event-%s-%d", ev.dir, i)
		p := b.newPhoto(id)
		at := ev.start.Add(time.Duration(r.IntN(3*24*3600)) * time.Second)
		out := []outFile{{fmt.Sprintf("%s/IMG_%04d.jpg", ev.dir, 1000+i), p.orig, at, id, VariantOriginal}}
		if r.IntN(100) < 28 { // a variant beside the original
			v := variants[r.IntN(len(variants))]
			ext := ".jpg"
			if v == VariantPNG {
				ext = ".png"
			}
			out = append(out, outFile{fmt.Sprintf("%s/IMG_%04d-%d%s", ev.dir, 1000+i, 1+r.IntN(3), ext), p.variantData(v), at.Add(time.Hour), id, v})
		}
		if r.IntN(100) < 7 { // sent to someone, kept in the downloads
			out = append(out, outFile{fmt.Sprintf("%s/IMG_%05d.jpg", shared, g), p.orig, at.Add(48 * time.Hour), id, "exact copy"})
			if r.IntN(2) == 0 {
				out = append(out, outFile{fmt.Sprintf("%s/IMG-WA%05d.jpg", shared, g), p.variantData(VariantMessaging), at.Add(48 * time.Hour), id, VariantMessaging})
			}
		}
		return out
	}, func(_ int, files []outFile) { b.emit(files) })
}

type supplier struct {
	dir, theme, title, line string
	aliases                 []string
	months                  []int
}

var suppliers = []supplier{
	{"Factures Orange", "Factures de téléphonie", "FACTURE MOBILE ORANGE", "Forfait mobile 80 Go", []string{"Téléphonie", "Factures", "Abonnements"}, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
	{"Factures Free", "Factures de téléphonie", "FACTURE INTERNET FREE", "Abonnement fibre", []string{"Internet", "Factures", "Abonnements"}, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
	{"Assurance habitation MAIF", "Assurances", "AVIS D'ÉCHÉANCE MAIF", "Assurance multirisque habitation", []string{"Assurance", "Contrats d'assurance"}, []int{1, 4, 7, 10}},
	{"Assurance auto", "Assurances", "AVIS D'ÉCHÉANCE ASSURANCE AUTO", "Assurance automobile tous risques", []string{"Assurance", "Contrats d'assurance"}, []int{2, 8}},
	{"Relevés Crédit Agricole", "Relevés bancaires", "RELEVÉ DE COMPTE CRÉDIT AGRICOLE", "Compte courant", []string{"Banque", "Comptes bancaires", "Relevés de compte"}, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}},
	{"Mutuelle santé", "Santé", "DÉCOMPTE DE REMBOURSEMENT MUTUELLE", "Consultation généraliste", []string{"Remboursements", "Mutuelle", "Santé et soins"}, []int{3, 6, 9, 12}},
	{"Taxe foncière", "Impôts locaux", "AVIS DE TAXE FONCIÈRE", "Taxe foncière résidence principale", []string{"Impôts", "Taxes", "Fiscalité"}, []int{9}},
	{"Navigo et transports", "Transports", "JUSTIFICATIF D'ABONNEMENT TRANSPORT", "Abonnement annuel zones 1 à 5", []string{"Abonnements", "Mobilité"}, []int{1, 7}},
}

func (b *builder) statement(rel string, s supplier, year, month int) {
	r := b.rng("statement:" + rel)
	b.pdfAt(rel, inYear(r, year), []string{
		s.title,
		fmt.Sprintf("Référence : %d-%04d-%04d", year, r.IntN(10000), r.IntN(10000)),
		fmt.Sprintf("Période : %s %d", frMonths[month-1], year),
		fmt.Sprintf("Détail : %s", s.line),
		fmt.Sprintf("Montant TTC : %d,%02d €", 8+r.IntN(240), r.IntN(100)),
		"Règlement par prélèvement automatique",
	})
}

// pdfAt writes a one-page PDF with a text layer, dated at.
func (b *builder) pdfAt(rel string, at time.Time, lines []string) *FileLabel {
	l, _ := b.pdfData(rel, at, lines)
	return l
}

// pdfData is pdfAt that also returns the bytes, for the callers that copy them.
func (b *builder) pdfData(rel string, at time.Time, lines []string) (*FileLabel, []byte) {
	data := textPDF([][]string{lines})
	l := b.put(rel, data, at)
	l.PDF = &PDFLabel{Pages: 1, TextLayer: true, ExpectedWords: expectedWords(lines, false)}
	return l, data
}

// buildBulkPapers adds supplier folders (invoices, statements, notices), one
// folder per year, plus the scans that need OCR.
func (b *builder) buildBulkPapers(s bulkScale) {
	b.mixed("Documents/Administratif")
	for _, sup := range suppliers {
		dir := "Documents/Administratif/" + sup.dir
		b.block(dir, sup.theme, sup.aliases...)
		for i := range s.paperYears {
			year := 2024 - i
			ydir := fmt.Sprintf("%s/%d", dir, year)
			b.block(ydir, sup.theme, sup.aliases...)
			for _, m := range sup.months {
				b.statement(fmt.Sprintf("%s/%s-%d-%02d.pdf", ydir, strings.ToLower(strings.Fields(sup.dir)[len(strings.Fields(sup.dir))-1]), year, m), sup, year, m)
			}
		}
	}
	if s.ocrScans > 0 {
		b.block("Documents/Administratif/Courriers scannés", "Courrier administratif", "Courriers", "Administratif", "Papiers")
		for i := range s.ocrScans {
			r := b.rng(fmt.Sprintf("ocr:%d", i))
			b.pdf(fmt.Sprintf("Documents/Administratif/Courriers scannés/courrier-%03d.pdf", i+1), true, []string{
				"COURRIER ADMINISTRATIF",
				fmt.Sprintf("Dossier numero %d", 100000+r.IntN(900000)),
				"Objet : " + pick(r, []string{"demande de justificatif de domicile", "attestation de paiement", "avis de modification de contrat", "relance pour piece manquante"}),
				"Merci de repondre dans un delai de quinze jours",
			})
		}
	}
}

type projectType struct {
	typ, theme  string
	aliases     []string
	markers     []string
	srcDir, ext string
	extra       []string
}

var projectTypes = []projectType{
	{"go", themeCode, codeAliases, []string{"go.mod"}, "internal/%s", ".go", []string{"main.go", "README.md"}},
	{"node", themeCode, codeAliases, []string{"package.json"}, "src/%s", ".ts", []string{"README.md", "tsconfig.json"}},
	{"python", themeCode, codeAliases, []string{"pyproject.toml"}, "src/%s", ".py", []string{"README.md", "tests/test_main.py"}},
	{"rust", themeCode, codeAliases, []string{"Cargo.toml"}, "src/%s", ".rs", []string{"src/main.rs", "Cargo.lock"}},
	{"java", themeCode, codeAliases, []string{"pom.xml"}, "src/main/java/%s", ".java", []string{"README.md"}},
	{"php", "Site web", []string{"Développement web", themeCode}, []string{"composer.json"}, "src/%s", ".php", []string{"public/index.php"}},
	{"ruby", themeCode, codeAliases, []string{"Gemfile"}, "lib/%s", ".rb", []string{"README.md"}},
	{"hugo", "Site web", []string{"Blog", "Développement web"}, []string{"hugo.toml"}, "content/posts/%s", ".md", []string{"layouts/index.html"}},
}

// buildBulkProjects adds code projects, flat and grouped by client, and
// creative projects. A few files repeat across projects (LICENSE).
func (b *builder) buildBulkProjects(s bulkScale) {
	clients := []string{"Client Dupont", "Client Martin", "Client Bernard", "Association du quartier", "Freelance"}
	for _, c := range clients {
		b.mixed("Projets/" + c)
	}
	used := map[string]bool{}
	for i := range s.projects {
		r := b.rng(fmt.Sprintf("project:%d", i))
		pt := projectTypes[i%len(projectTypes)]
		name := pick(r, adjectives) + "-" + pick(r, nouns)
		parent := "Projets"
		if i%3 == 0 {
			parent += "/" + pick(r, clients)
		}
		path := parent + "/" + name
		if used[path] {
			path = fmt.Sprintf("%s-%d", path, i)
		}
		used[path] = true
		n := 4 + r.IntN(s.filesPerProject)
		if i%40 == 7 { // a big one
			n = 10 * s.filesPerProject
		}
		files := append([]string{"LICENSE"}, pt.extra...)
		for k := range n {
			files = append(files, fmt.Sprintf(pt.srcDir+"/module_%03d%s", name, k, pt.ext))
		}
		b.setWindow(path, day(2012+r.IntN(12), time.Month(1+r.IntN(12)), 1), 200)
		b.project(projSpec{path: path, typ: pt.typ, category: CategoryCode, theme: pt.theme, aliases: pt.aliases, markers: pt.markers, files: files})
	}

	for i := range s.creative {
		r := b.rng(fmt.Sprintf("creative:%d", i))
		name := capitalize(pick(r, nouns)) + " " + pick(r, adjectives) + fmt.Sprintf(" %d", 2015+r.IntN(10))
		switch i % 3 {
		case 0:
			p := "Créations/Montages/" + name
			b.project(projSpec{path: p, typ: "premiere", category: CategoryCreative, theme: themeVideo, aliases: []string{"Vidéo", "Montage"},
				markers: []string{name + ".prproj"}, files: []string{"Footage/clip001.mp4", "Footage/clip002.mp4", "Exports/final.mp4"}})
		case 1:
			p := "Créations/3D/" + name
			b.project(projSpec{path: p, typ: "blender", category: CategoryCreative, theme: "Modélisation 3D", aliases: []string{"Blender", "3D"},
				markers: []string{"scene.blend"}, files: []string{"textures/a.png", "textures/b.png", "renders/final.jpg"}})
		default:
			p := "Créations/Musique/" + name
			b.project(projSpec{path: p, typ: "ableton", category: CategoryCreative, theme: "Musique", aliases: []string{"Production musicale", "Audio"},
				markers: []string{"Session.als"}, files: []string{"Samples/kick.wav", "Samples/snare.wav", "Recorded/take1.wav"}})
		}
	}
}

// buildBulkDumps adds the flat folders with thousands of direct children that
// real archives have: a phone import, an old downloads folder, a scanner's
// output. Each holds exact copies of its own files.
func (b *builder) buildBulkDumps(s bulkScale) {
	// Phone import: pictures, a share duplicated by the import tool.
	phone := "Photos/Import téléphone"
	b.dir(phone, DirLabel{Kind: KindThematicBlock, Theme: "Photos", ThemeAliases: []string{"Photographies", "Photos de famille"}, Protected: true})
	parallel(s.phoneDump, func(i int) []outFile {
		r := b.rng(fmt.Sprintf("phone:%d", i))
		at := day(2016+r.IntN(8), time.Month(1+r.IntN(12)), 1+r.IntN(27)).Add(time.Duration(r.IntN(86400)) * time.Second)
		id := fmt.Sprintf("bulk-phone-%d", i)
		p := b.newPhotoSized(id, 320, 240)
		name := fmt.Sprintf("%s/IMG_%s_%06d", phone, at.Format("20060102"), i)
		out := []outFile{{name + ".jpg", p.orig, at, id, VariantOriginal}}
		switch k := r.IntN(100); {
		case k < 9:
			out = append(out, outFile{name + " (1).jpg", p.orig, at, id, "exact copy"})
		case k < 14:
			out = append(out, outFile{name + "_small.jpg", p.variantData(VariantSmall), at, id, VariantSmall})
		}
		return out
	}, func(_ int, files []outFile) { b.emit(files) })

	// Old downloads: everything, with repeats.
	dl := "Téléchargements/Anciens téléchargements"
	b.dir(dl, DirLabel{Kind: KindMixed, GenericName: true})
	type item struct {
		l    *FileLabel
		data []byte
		name string
	}
	var made []item
	for i := range s.downloadsDump {
		r := b.rng(fmt.Sprintf("dl:%d", i))
		at := day(2014+r.IntN(10), time.Month(1+r.IntN(12)), 1+r.IntN(27))
		if len(made) > 20 && r.IntN(100) < 8 {
			src := made[r.IntN(len(made))]
			ext := src.name[strings.LastIndex(src.name, "."):]
			base := strings.TrimSuffix(src.name, ext)
			b.copyOf(fmt.Sprintf("%s/%s (copie %d)%s", dl, base, i, ext), src.l, src.data, at.AddDate(0, 0, 3))
			continue
		}
		base := fmt.Sprintf("%s-%d-%04d", pick(r, words), at.Year(), i)
		var data []byte
		var ext string
		var lines []string
		switch k := r.IntN(100); {
		case k < 30:
			ext, data = ".txt", []byte(fmt.Sprintf("%s\n%s", base, noteBody(b, base)))
		case k < 45:
			ext, data = ".csv", []byte(fmt.Sprintf("id;libelle;montant\n%d;%s;%d,%02d\n%d;%s;%d,%02d\n", i, pick(r, words), r.IntN(500), r.IntN(100), i+1, pick(r, words), r.IntN(500), r.IntN(100)))
		case k < 60:
			lines = []string{strings.ToUpper(pick(r, words)) + " " + base, fmt.Sprintf("Montant : %d euros", r.IntN(2000)), pick(r, nouns) + " " + pick(r, adjectives) + " document"}
			ext, data = ".pdf", textPDF([][]string{lines})
		case k < 72:
			ext, data = ".jpg", encodeJPEG(b.renderScene(fmt.Sprintf("bulk-dl-%d", i), 320, 240), 80)
		case k < 80:
			ext, data = ".zip", zipOf([2]string{base + ".txt", noteBody(b, base)})
		case k < 88:
			ext, data = ".exe", b.fakeBinary(base, hdrPE, 2000+r.IntN(6000))
		case k < 94:
			ext, data = ".mp3", b.fakeBinary(base, hdrMP3, 3000+r.IntN(6000))
		default:
			ext, data = ".md", []byte("# "+base+"\n\n"+noteBody(b, base))
		}
		name := base + ext
		l := b.put(dl+"/"+name, data, at)
		if ext == ".jpg" {
			l.ImageID = fmt.Sprintf("bulk-dl-%d", i)
			l.Variant = VariantOriginal
		}
		if ext == ".pdf" {
			l.PDF = &PDFLabel{Pages: 1, TextLayer: true, ExpectedWords: expectedWords(lines, false)}
		}
		made = append(made, item{l, data, name})
	}

	// Scanner output: one small document per file.
	scan := "Documents/Scans vrac"
	b.dir(scan, DirLabel{Kind: KindMixed})
	var prev []byte
	var prevL *FileLabel
	for i := range s.scanDump {
		r := b.rng(fmt.Sprintf("scan:%d", i))
		at := day(2015+r.IntN(9), time.Month(1+r.IntN(12)), 1+r.IntN(27))
		name := fmt.Sprintf("%s/scan_%05d.pdf", scan, i+1)
		if prevL != nil && r.IntN(100) < 6 { // the scanner sent it twice
			b.copyOf(name, prevL, prev, at)
			continue
		}
		lines := []string{
			strings.ToUpper(pick(r, words)) + " " + pick(r, nouns),
			fmt.Sprintf("Référence %d-%05d", at.Year(), r.IntN(100000)),
			fmt.Sprintf("Date : %d %s %d", 1+r.IntN(27), frMonths[at.Month()-1], at.Year()),
			fmt.Sprintf("Montant : %d,%02d euros", r.IntN(1500), r.IntN(100)),
		}
		prevL, prev = b.pdfData(name, at, lines)
	}
}

// buildBulkDeep adds chains of folders, each level holding a few files: the
// leftovers of a backup copied into a backup.
func (b *builder) buildBulkDeep(s bulkScale) {
	levels := []string{"Mes documents", "Anciens", "Divers", "Travail", "Archives", "Projets finis", "Copie de sauvegarde", "Dossier perso", "Scans",
		"Courrier", "Administratif", "Papiers", "Brouillons", "Version finale", "Pièces jointes", "Export", "Ancien bureau", "Ancien ordinateur",
		"Documents et paramètres", "Mes images", "Nouveau dossier", "Sauvegarde 2011", "Sauvegarde 2012", "Sauvegarde 2013", "À trier", "Reste"}
	leaves := []struct {
		theme string
		al    []string
		file  string
	}{
		{"Impôts", []string{"Fiscalité", "Impôts sur le revenu"}, "avis-imposition"},
		{"Cuisine", []string{"Recettes", "Cuisine et recettes"}, "recette"},
		{"Cours", []string{"Études", "Notes de cours"}, "cours"},
		{"Santé", []string{"Médical", "Santé et soins"}, "ordonnance"},
		{"Logement", []string{"Maison", "Papiers du logement"}, "bail"},
	}
	genericLevels := map[string]bool{"Divers": true, "Anciens": true, "Nouveau dossier": true, "À trier": true, "Reste": true, "Export": true}
	b.dir("Sauvegardes", DirLabel{Kind: KindMixed})
	for c := range s.chains {
		r := b.rng(fmt.Sprintf("chain:%d", c))
		cur := fmt.Sprintf("Sauvegardes/Ancien PC %d", c+1)
		b.dir(cur, DirLabel{Kind: KindMixed})
		start := day(2009+r.IntN(5), 1, 1)
		for d := range s.chainDepth {
			name := levels[(c*7+d*3)%len(levels)]
			if d == s.chainDepth-1 {
				lf := leaves[c%len(leaves)]
				cur += "/" + lf.theme + " " + fmt.Sprint(2009+c)
				b.dir(cur, DirLabel{Kind: KindThematicBlock, Theme: lf.theme, ThemeAliases: lf.al})
				for i := range 4 {
					b.text(fmt.Sprintf("%s/%s-%d.txt", cur, lf.file, i+1), fmt.Sprintf("%s %d\n%s", lf.theme, i+1, noteBody(b, cur+fmt.Sprint(i))), start.AddDate(0, d, i))
				}
				break
			}
			cur += "/" + name
			b.dir(cur, DirLabel{Kind: KindMixed, GenericName: genericLevels[name]})
			for i := range 1 + r.IntN(3) {
				b.text(fmt.Sprintf("%s/fichier-%d.txt", cur, i+1), fmt.Sprintf("%s\n%s", cur, noteBody(b, cur+fmt.Sprint(i))), start.AddDate(0, d, i))
			}
		}
	}
}

// buildBulkOddNames adds what breaks naive code: names in other scripts, very
// long names, files without an extension.
func (b *builder) buildBulkOddNames() {
	intl := "Documents/Correspondance internationale"
	b.block(intl, "Correspondance", "Courrier", "Lettres", "Correspondance personnelle")
	for _, f := range []struct{ name, text string }{
		{"日本語の手紙.txt", "拝啓 お元気ですか。来月東京に行く予定です。\n"},
		{"письмо-маме.txt", "Здравствуй, мама! Как у вас дела? Скоро приеду в гости.\n"},
		{"رسالة.txt", "مرحبا! أتمنى أن تكونوا بخير. سأزوركم قريبا.\n"},
		{"Επιστολή.md", "# Γράμμα\n\nΑγαπητέ φίλε, τι κάνεις; Θα έρθω σύντομα.\n"},
		{"편지.txt", "안녕하세요. 잘 지내시죠? 곧 방문하겠습니다.\n"},
		{"Brief an Müller & Söhne (Rückfrage).txt", "Sehr geehrte Damen und Herren, wir bitten um Rückmeldung.\n"},
		{"lettre à François — ça va ? 100%.txt", "Cher François, je t'écris à propos du voyage.\n"},
		{"🎉 fête.txt", "Le programme de la fête : musique, gâteau, photos.\n"},
	} {
		b.text(intl+"/"+f.name, f.text, day(2019, 5, 1))
	}

	long := "Documents/Noms très longs"
	b.block(long, "Courrier administratif", "Courriers", "Administratif", "Papiers")
	for i := range 6 {
		r := b.rng(fmt.Sprintf("long:%d", i))
		var parts []string
		for len(strings.Join(parts, " ")) < 120+i*20 {
			parts = append(parts, pick(r, words), pick(r, nouns))
		}
		name := strings.Join(parts, " ")
		b.text(fmt.Sprintf("%s/%s.txt", long, name), "Un fichier dont le nom est très long.\n", day(2021, 3, 1+i))
	}

	none := "Divers/Sans extension"
	b.dir(none, DirLabel{Kind: KindMixed, GenericName: true})
	b.text(none+"/LICENSE", "MIT License\n\nPermission is hereby granted, free of charge, to any person obtaining a copy of this software.\n", day(2020, 1, 1))
	b.text(none+"/README", "Notes de l'ancien projet : voir le dossier parent.\n", day(2020, 1, 2))
	b.text(none+"/notes", "à faire demain : relire le contrat\n", day(2020, 1, 3))
	b.text(none+"/config", "host=localhost\nport=8080\n", day(2020, 1, 4))
	b.put(none+"/data", b.fakeBinary("noext-data", nil, 4000), day(2020, 1, 5))
	b.put(none+"/binaire", b.fakeBinary("noext-bin", []byte("\x7fELF\x02\x01\x01\x00"), 6000), day(2020, 1, 6))
	b.put(none+"/sauvegarde", zipOf([2]string{"a.txt", "contenu\n"}), day(2020, 1, 7))
}

// buildBulkArchives adds zip archives of notes and documents.
func (b *builder) buildBulkArchives(s bulkScale) {
	b.dir("Archives", DirLabel{Kind: KindMixed})
	for i := range s.zips {
		r := b.rng(fmt.Sprintf("zip:%d", i))
		year := 2010 + r.IntN(14)
		name := fmt.Sprintf("Archives/%s-%d-%03d.zip", pick(r, words), year, i)
		var entries [][2]string
		for j := range 2 + r.IntN(4) {
			entries = append(entries, [2]string{fmt.Sprintf("%s-%d.txt", pick(r, words), j), noteBody(b, name+fmt.Sprint(j))})
		}
		b.put(name, zipOf(entries...), inYear(r, year))
	}
}

// buildBulkClients adds one folder per customer: thousands of sub-folders of one
// folder, each with a couple of small files.
func (b *builder) buildBulkClients(s bulkScale) {
	dir := "Documents/Dossiers clients"
	al := []string{"Clients", "Comptabilité", "Dossiers de facturation"}
	b.block(dir, "Dossiers clients", al...)
	for i := range s.manyDirs {
		r := b.rng(fmt.Sprintf("client:%d", i))
		d := fmt.Sprintf("%s/Client %05d", dir, i+1)
		b.block(d, "Dossiers clients", al...)
		at := day(2013+r.IntN(11), time.Month(1+r.IntN(12)), 1+r.IntN(27))
		b.text(d+"/devis.txt", fmt.Sprintf("Devis n° %05d\nClient : %s %s\nMontant : %d euros\n", i+1, pick(r, firstNames), pick(r, nouns), 100+r.IntN(9000)), at)
		b.text(d+"/notes.txt", noteBody(b, d), at.AddDate(0, 0, 2))
	}
}
