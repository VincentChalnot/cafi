package staging

import "os"

// PrivateFile creates a request-local descriptor. Unlink it before writing
// any bytes so even process death cannot leave a recoverable original.
func PrivateFile() (*os.File, error) { return PrivateFileIn("") }

// PrivateFileIn is PrivateFile in dir ("" for the system temporary directory).
func PrivateFileIn(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, "cafi-transfer-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// OpenLocal opens a file below root for reading, each component relative to its
// parent and without following any link: the descriptor cannot leave root.
// Callers stat and read this descriptor only, never the path again.
func OpenLocal(root, folder, name string) (*os.File, error) { return openLocal(root, folder, name) }
