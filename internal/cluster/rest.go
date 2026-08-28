// Package cluster queries the Couchbase management REST API.
package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/santoshcheethiralame-dot/highwater/internal/config"
)

// Client talks to the cluster's management port (8091).
type Client struct {
	cfg  config.Cluster
	http *http.Client
}

func New(cfg config.Cluster) *Client {
	return &Client{cfg: cfg, http: &http.Client{Timeout: 10 * time.Second}}
}

// Node is one member of the cluster.
type Node struct {
	Hostname          string   `json:"hostname"`
	Status            string   `json:"status"`
	ClusterMembership string   `json:"clusterMembership"`
	Services          []string `json:"services"`
	Version           string   `json:"version"`
}

// Pool is the subset of /pools/default that Highwater cares about.
type Pool struct {
	Name          string `json:"name"`
	Nodes         []Node `json:"nodes"`
	Balanced      bool   `json:"balanced"`
	RebalanceStat string `json:"rebalanceStatus"`
}

// Bucket is the subset of the bucket endpoint that Highwater cares about.
type Bucket struct {
	Name             string `json:"name"`
	ReplicaNumber    int    `json:"replicaNumber"`
	StorageBackend   string `json:"storageBackend"`
	NumVBuckets      int    `json:"numVBuckets"`
	VBucketServerMap struct {
		ServerList []string `json:"serverList"`
		VBucketMap [][]int  `json:"vBucketMap"`
	} `json:"vBucketServerMap"`
}

// VBucketCount reports how many vBuckets the bucket has. Couchbase only added
// the explicit numVBuckets field recently, so fall back to the map length.
func (b Bucket) VBucketCount() int {
	if b.NumVBuckets > 0 {
		return b.NumVBuckets
	}
	return len(b.VBucketServerMap.VBucketMap)
}

// Majority is the number of Data nodes that must acknowledge a durable write.
// Couchbase caps this at 2: with either one or two replicas the majority is
// still two nodes, so at two replicas a durable write is acknowledged by a
// *minority* of replicas. That asymmetry is invariant I10.
func (b Bucket) Majority() int {
	if b.ReplicaNumber == 0 {
		return 1
	}
	return 2
}

func (c *Client) Pool(ctx context.Context) (*Pool, error) {
	var p Pool
	if err := c.get(ctx, "/pools/default", &p); err != nil {
		return nil, err
	}
	return &p, nil
}

func (c *Client) Bucket(ctx context.Context, name string) (*Bucket, error) {
	var b Bucket
	if err := c.get(ctx, "/pools/default/buckets/"+name, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

// get issues an authenticated GET against the first node that answers, so a
// single downed node does not blind the harness.
func (c *Client) get(ctx context.Context, path string, out any) error {
	var lastErr error
	for i := range c.cfg.Nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.RESTAddr(i)+path, nil)
		if err != nil {
			return err
		}
		req.SetBasicAuth(c.cfg.Username, c.cfg.Password)

		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body := resp.Body
		if resp.StatusCode != http.StatusOK {
			body.Close()
			lastErr = fmt.Errorf("%s %s: %s", req.Method, path, resp.Status)
			continue
		}
		err = json.NewDecoder(body).Decode(out)
		body.Close()
		return err
	}
	return fmt.Errorf("all nodes unreachable: %w", lastErr)
}
