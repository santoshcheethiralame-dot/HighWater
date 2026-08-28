// Package config holds the connection settings for a Highwater run.
package config

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// EnvFile is written by cluster.sh with the addresses the cluster actually
// reports for itself. Reading it rather than hardcoding a subnet matters:
// WSL2's own eth0 sits on a 172.x range that varies per machine, so cluster.sh
// probes for a non-conflicting subnet at creation time and records the result.
const EnvFile = ".highwater.env"

// Cluster describes how to reach the Couchbase cluster under test.
type Cluster struct {
	// Nodes are the individual node addresses. A DCP client opens a stream per
	// vBucket against whichever node holds that vBucket's active copy, so every
	// one of these must be reachable — not just the bootstrap node.
	//
	// These must match what the cluster map reports. A node's identity in
	// Couchbase is whatever it was initialized with, and a DCP client dials
	// exactly that; a mismatch bootstraps cleanly and then fails on most streams.
	Nodes    []string
	Username string
	Password string
	Bucket   string
}

// Default resolves settings from, in order: the process environment, then
// .highwater.env found by walking up from the working directory, then built-in
// fallbacks.
func Default() Cluster {
	return Cluster{
		Nodes:    strings.Split(lookup("HW_NODES", "10.88.0.11,10.88.0.12,10.88.0.13"), ","),
		Username: lookup("HW_USER", "Administrator"),
		Password: lookup("HW_PASS", "highwater"),
		Bucket:   lookup("HW_BUCKET", "hw-r1"),
	}
}

// ConnString renders the node list as a couchbase:// connection string.
func (c Cluster) ConnString() string {
	return "couchbase://" + strings.Join(c.Nodes, ",")
}

// RESTAddr returns the management endpoint for node i.
func (c Cluster) RESTAddr(i int) string {
	return "http://" + c.Nodes[i] + ":8091"
}

var (
	fileOnce sync.Once
	fileEnv  map[string]string
)

func lookup(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	fileOnce.Do(func() { fileEnv = loadEnvFile() })
	if v, ok := fileEnv[key]; ok && v != "" {
		return v
	}
	return fallback
}

// loadEnvFile walks up from the working directory looking for EnvFile, so the
// harness works from anywhere in the repo rather than only from its root.
func loadEnvFile() map[string]string {
	out := map[string]string{}

	dir, err := os.Getwd()
	if err != nil {
		return out
	}
	var path string
	for {
		candidate := filepath.Join(dir, EnvFile)
		if _, err := os.Stat(candidate); err == nil {
			path = candidate
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return out
		}
		dir = parent
	}

	f, err := os.Open(path)
	if err != nil {
		return out
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(key)] = strings.Trim(strings.TrimSpace(value), `"'`)
	}
	return out
}
