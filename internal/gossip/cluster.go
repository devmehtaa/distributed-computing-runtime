// Package gossip wraps memberlist's SWIM-style membership protocol for
// coordinator discovery. Gossip finds peers quickly; Raft decides which peer
// may commit scheduler state.
package gossip

import (
	"fmt"
	"net"
	"strings"

	"github.com/hashicorp/memberlist"
)

type Config struct {
	Name     string
	BindAddr string
	Join     []string
}
type Cluster struct{ list *memberlist.Memberlist }

func New(cfg Config) (*Cluster, error) {
	if cfg.Name == "" || cfg.BindAddr == "" {
		return nil, fmt.Errorf("gossip name and bind address are required")
	}
	host, portText, err := net.SplitHostPort(cfg.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("parse gossip bind address: %w", err)
	}
	port, err := net.LookupPort("udp", portText)
	if err != nil {
		return nil, err
	}
	mconfig := memberlist.DefaultLANConfig()
	mconfig.Name, mconfig.BindAddr, mconfig.BindPort = cfg.Name, host, port
	list, err := memberlist.Create(mconfig)
	if err != nil {
		return nil, err
	}
	cluster := &Cluster{list: list}
	peers := make([]string, 0, len(cfg.Join))
	for _, peer := range cfg.Join {
		if trimmed := strings.TrimSpace(peer); trimmed != "" {
			peers = append(peers, trimmed)
		}
	}
	if len(peers) > 0 {
		if _, err := list.Join(peers); err != nil {
			list.Shutdown()
			return nil, err
		}
	}
	return cluster, nil
}
func (c *Cluster) Members() []*memberlist.Node { return c.list.Members() }
func (c *Cluster) Close() error                { return c.list.Shutdown() }
