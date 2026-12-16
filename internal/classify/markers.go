package classify

import "strings"

// markerThemes maps what the marker detection (C2) found to a theme, in French:
// the baseline verdict on a project root that stands without the model. The
// model refines it when it runs.
var markerThemes = map[string]string{
	"premiere": "Montage vidéo", "davinci": "Montage vidéo", "kdenlive": "Montage vidéo", "finalcut": "Montage vidéo", "aftereffects": "Montage vidéo",
	"ableton": "Musique", "reaper": "Musique", "flstudio": "Musique", "logic": "Musique", "cubase": "Musique", "audacity": "Musique",
	"lightroom": "Photographie", "capture-one": "Photographie",
	"blender": "Modélisation 3D", "maya": "Modélisation 3D",
	"unity": "Jeux vidéo", "unreal": "Jeux vidéo", "godot": "Jeux vidéo",
	"latex": "Rédaction", "kicad": "Électronique", "arduino": "Électronique", "platformio": "Électronique",
}

// MarkerTheme returns the baseline theme of a detected project.
func MarkerTheme(projectType, category string) string {
	if t, ok := markerThemes[strings.ToLower(projectType)]; ok {
		return t
	}
	switch category {
	case "code":
		return "Développement logiciel"
	case "creative":
		return "Création"
	}
	return "Projet"
}
