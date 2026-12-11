package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadMissingFile(t *testing.T) {
	if _, err := Read("nope.yaml"); err == nil {
		t.Fatal("缺文件应返回 error(fail-fast,不静默空 map)")
	}
}

func TestReadYaml(t *testing.T) {
	p := filepath.Join(t.TempDir(), "c.yaml")
	os.WriteFile(p, []byte("skynet:\n  server_type: game\n"), 0o600)
	m, err := Read(p)
	if err != nil {
		t.Fatal(err)
	}
	sub := m["skynet"].(map[string]any)
	if v := sub["server_type"]; v != "game" {
		t.Fatalf("server_type = %v, want game", v)
	}
}

func TestReadBadYaml(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.yaml")
	os.WriteFile(p, []byte("a: ["), 0o600)
	if _, err := Read(p); err == nil {
		t.Fatal("非法 yaml 应返回 error")
	}
}
