// Package config holds the connection settings for a Highwater run.
package config

import (
	"os"
	"strings"
)

// Cluster describes how to reach the Couchbase cluster under test.
type Cluster struct {
	// Nodes are the individual node hostnames. A DCP client connects to every
	// node directly rather than through a single endpoint, so each of these must
	// resolve from wherever the harness runs.
	Nodes    []string
	Username string
	Password string
	Bucket   string
}

// Default returns the settings for the local 3-node Docker cluster created by
// cluster.sh, overridable through the environment.
func Default() Cluster {
	return Cluster{
		Nodes:    splitEnv("HW_NODES", "hw1,hw2,hw3"),
		Username: env("HW_USER", "Administrator"),
		Password: env("HW_PASS", "highwater"),
		Bucket:   env("HW_BUCKET", "hw-r1"),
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

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitEnv(key, fallback string) []string {
	return strings.Split(env(key, fallback), ",")
}
