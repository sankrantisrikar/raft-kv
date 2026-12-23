package storage

import (
	"io"
	"os"
	"path/filepath"
)

// OSFile is a File on a real disk.
type OSFile struct {
	f      *os.File
	NoSync bool // For the benchmark only: skip the flush, and lose data if the machine stops.
}

// OpenFile opens or creates the file, and syncs the directory so that the name survives too.
func OpenFile(path string) (*OSFile, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	d, err := os.Open(dir)
	if err == nil {
		err = d.Sync()
		d.Close()
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return &OSFile{f: f}, nil
}

// ReadAll returns the whole contents.
func (o *OSFile) ReadAll() ([]byte, error) {
	if _, err := o.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(o.f)
}

func (o *OSFile) Write(p []byte) (int, error) { return o.f.Write(p) }

// Truncate cuts the file to size bytes.
func (o *OSFile) Truncate(size int64) error { return o.f.Truncate(size) }

// Sync flushes to the device. On macOS, Go uses F_FULLFSYNC, which also empties the drive's cache.
func (o *OSFile) Sync() error {
	if o.NoSync {
		return nil
	}
	return o.f.Sync()
}

// Close closes the file.
func (o *OSFile) Close() error { return o.f.Close() }
