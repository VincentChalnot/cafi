package fixtures

import (
	"bytes"
	"fmt"
	"strings"
)

// Kinds of deliberate damage, the values of FileLabel.Broken.
const (
	BrokenTruncatedPDF   = "truncated_pdf"   // the first half of a valid PDF
	BrokenGarbagePDF     = "garbage_pdf"     // a PDF header followed by noise
	BrokenEmptyFile      = "empty_file"      // zero bytes, named .pdf
	BrokenEncryptedPDF   = "encrypted_pdf"   // asks for a password
	BrokenTruncatedImage = "truncated_image" // the first part of a JPEG
	BrokenCorruptImage   = "corrupt_image"   // a PNG whose pixel data is damaged
	BrokenCorruptArchive = "corrupt_archive" // a zip without its central directory
	BrokenGarbageVideo   = "garbage_video"   // an MP4 header followed by noise
	BrokenInvalidText    = "invalid_text"    // a text file that is not valid UTF-8 (Latin-1)
)

// brokenDir is where the damaged files are: an interrupted transfer into the
// downloads folder.
const brokenDir = "Téléchargements/Interrompus"

// buildBroken adds files that processors and decoders must survive: they are
// expected to fail (or to yield nothing) without taking the pipeline down. They
// let an instance show processing errors from real backend behaviour. The
// manifest labels each one (FileLabel.Broken); duplicates and statistics count
// them like any file.
func (b *builder) buildBroken() {
	b.dir(brokenDir, DirLabel{Kind: KindMixed})
	mark := func(l *FileLabel, kind string) { l.Broken = kind }

	full := textPDF([][]string{
		{"RAPPORT ANNUEL 2021", "Résultats de l'exercice et perspectives", "Chiffre d'affaires en hausse de douze pour cent"},
		{"ANNEXES", "Tableau des effectifs par service", "Répartition géographique des agences"},
		{"CONCLUSION", "Les objectifs de l'année suivante sont confirmés"},
	})
	mark(b.put(brokenDir+"/rapport-annuel-2021.pdf", full[:len(full)/2]), BrokenTruncatedPDF)

	r := b.rng("broken:garbage")
	noise := make([]byte, 3000)
	for i := range noise {
		noise[i] = byte(r.UintN(256))
	}
	mark(b.put(brokenDir+"/contrat-signé.pdf", append([]byte("%PDF-1.4\n"), noise...)), BrokenGarbagePDF)
	mark(b.put(brokenDir+"/scan-vide.pdf", nil), BrokenEmptyFile)
	mark(b.put(brokenDir+"/facture-protégée.pdf", encryptedPDF()), BrokenEncryptedPDF)

	jpg := encodeJPEG(b.renderScene("broken-jpeg", 640, 480), 90)
	mark(b.put(brokenDir+"/photo-interrompue.jpg", jpg[:len(jpg)*2/5]), BrokenTruncatedImage)

	png := encodePNG(b.renderScene("broken-png", 320, 240))
	damaged := append([]byte(nil), png...)
	for i := len(damaged) / 2; i < len(damaged)/2+64; i++ {
		damaged[i] ^= 0xA5
	}
	mark(b.put(brokenDir+"/capture-écran.png", damaged), BrokenCorruptImage)

	zip := zipOf([2]string{"comptes.csv", "date;libelle;montant\n2021-01-03;LOYER;-780,00\n"}, [2]string{"notes.txt", strings.Repeat("ligne de notes\n", 200)})
	mark(b.put(brokenDir+"/documents.zip", zip[:len(zip)-60]), BrokenCorruptArchive)

	mark(b.put(brokenDir+"/vidéo-téléphone.mp4", b.fakeBinary("broken-mp4", hdrMP4[:12], 800)), BrokenGarbageVideo)
	mark(b.put(brokenDir+"/export-ancien-logiciel.csv", []byte("nom;ville\nFran\xe7ois;Montr\xe9al\nJos\xe9;Qu\xe9bec\n")), BrokenInvalidText)
}

// encryptedPDF is a document whose pages cannot be read without a password: a
// standard security handler dictionary and an /Encrypt entry in the trailer.
func encryptedPDF() []byte {
	p := &pdfBuilder{}
	catalog := p.reserve()
	pagesObj := p.reserve()
	font := p.add([]byte("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"))
	content := p.add(p.stream("", []byte("BT /F1 11 Tf 50 780 Td (Contenu protege) Tj ET\n")))
	page := p.add([]byte(fmt.Sprintf(
		"<< /Type /Page /Parent %d 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 %d 0 R >> >> /Contents %d 0 R >>",
		pagesObj, font, content)))
	p.set(pagesObj, []byte(fmt.Sprintf("<< /Type /Pages /Kids [%d 0 R] /Count 1 >>", page)))
	p.set(catalog, []byte(fmt.Sprintf("<< /Type /Catalog /Pages %d 0 R >>", pagesObj)))
	hex32 := "<" + strings.Repeat("a1b2c3d4", 8) + ">"
	enc := p.add([]byte("<< /Filter /Standard /V 1 /R 2 /O " + hex32 + " /U " + hex32 + " /P -4 >>"))
	data := p.bytes(catalog)
	id := "<" + strings.Repeat("0f", 16) + ">"
	return bytes.Replace(data, []byte(fmt.Sprintf("/Root %d 0 R >>", catalog)), []byte(fmt.Sprintf("/Root %d 0 R /Encrypt %d 0 R /ID [%s %s] >>", catalog, enc, id, id)), 1)
}
