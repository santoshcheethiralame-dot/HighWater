package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadEnvFileWalksUpwards(t *testing.T) {
	// The harness is run from anywhere in the repo, so the env file has to be
	// found by walking up rather than assumed to be in the working directory.
	root := t.TempDir()
	nested := filepath.Join(root, "a", "b", "c")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "# generated\nHW_NODES=1.1.1.1,2.2.2.2\nHW_BUCKET=zzz\n"
	if err := os.WriteFile(filepath.Join(root, EnvFile), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Chdir(nested)
	got := loadEnvFile()

	if got["HW_NODES"] != "1.1.1.1,2.2.2.2" {
		t.Errorf("HW_NODES = %q, want the value from the parent directory", got["HW_NODES"])
	}
	if got["HW_BUCKET"] != "zzz" {
		t.Errorf("HW_BUCKET = %q, want zzz", got["HW_BUCKET"])
	}
}

func TestLoadEnvFileIgnoresCommentsAndBlanks(t *testing.T) {
	dir := t.TempDir()
	content := "\n# a comment\n\nHW_USER = spaced \nHW_PASS=\"quoted\"\nnot-a-pair\n"
	if err := os.WriteFile(filepath.Join(dir, EnvFile), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	got := loadEnvFile()
	if got["HW_USER"] != "spaced" {
		t.Errorf("HW_USER = %q, want %q (surrounding space trimmed)", got["HW_USER"], "spaced")
	}
	if got["HW_PASS"] != "quoted" {
		t.Errorf("HW_PASS = %q, want %q (quotes stripped)", got["HW_PASS"], "quoted")
	}
	if _, ok := got["not-a-pair"]; ok {
		t.Error("a line without = should be ignored, not stored")
	}
}

func TestMissingEnvFileIsNotAnError(t *testing.T) {
	t.Chdir(t.TempDir())
	if got := loadEnvFile(); len(got) != 0 {
		t.Errorf("loadEnvFile() = %v, want empty — a first run has no env file", got)
	}
}

func TestConnStringAndRESTAddr(t *testing.T) {
	c := Cluster{Nodes: []string{"10.0.0.1", "10.0.0.2"}}
	if got := c.ConnString(); got != "couchbase://10.0.0.1,10.0.0.2" {
		t.Errorf("ConnString() = %q", got)
	}
	// A DCP client must reach every node directly, so each one needs its own
	// management address rather than a single endpoint.
	if got := c.RESTAddr(1); got != "http://10.0.0.2:8091" {
		t.Errorf("RESTAddr(1) = %q", got)
	}
}
