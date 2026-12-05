package egress

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

type shardInstance struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// ShardSupervisor manages one or more isolated Mihomo shard child processes.
// When a shard process exits unexpectedly, onDown is invoked immediately so
// apiary-netd can close all EgressGates bound to that shard (Fail-Closed).
type ShardSupervisor struct {
	mihomoBin string
	configDir string
	onDown    func(shardID, reason string)
	onUp      func(shardID string)

	mu     sync.Mutex
	shards map[string]*shardInstance
}

func NewShardSupervisor(mihomoBin, configDir string, onDown func(shardID, reason string)) *ShardSupervisor {
	if mihomoBin == "" {
		mihomoBin = "mihomo"
	}
	return &ShardSupervisor{
		mihomoBin: mihomoBin,
		configDir: configDir,
		onDown:    onDown,
		shards:    make(map[string]*shardInstance),
	}
}

func (s *ShardSupervisor) SetOnUp(fn func(shardID string)) {
	s.mu.Lock()
	s.onUp = fn
	s.mu.Unlock()
}

// ApplyShard writes the shard YAML, waits for any previous shard process to release its ports,
// and starts the new shard without touching other shards.
func (s *ShardSupervisor) ApplyShard(shardID string, bindings []ShardBinding) error {
	yamlText, err := RenderMihomoShardYAML(bindings)
	if err != nil {
		return err
	}
	shardDir := filepath.Join(s.configDir, shardID)
	if err := os.MkdirAll(shardDir, 0o700); err != nil {
		return err
	}
	cfgPath := filepath.Join(shardDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlText), 0o600); err != nil {
		return err
	}

	s.mu.Lock()
	prev := s.shards[shardID]
	delete(s.shards, shardID)
	s.mu.Unlock()
	if prev != nil {
		prev.cancel()
		<-prev.done
	}

	ctx, cancel := context.WithCancel(context.Background())
	inst := &shardInstance{cancel: cancel, done: make(chan struct{})}
	s.mu.Lock()
	s.shards[shardID] = inst
	s.mu.Unlock()

	go s.watchLoop(ctx, inst.done, shardID, shardDir, cfgPath)
	return nil
}

// StopShard terminates a single shard and waits for its process to exit.
func (s *ShardSupervisor) StopShard(shardID string) {
	s.mu.Lock()
	prev := s.shards[shardID]
	delete(s.shards, shardID)
	s.mu.Unlock()
	if prev != nil {
		prev.cancel()
		<-prev.done
	}
}

func (s *ShardSupervisor) ShardIDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.shards))
	for id := range s.shards {
		out = append(out, id)
	}
	return out
}

func (s *ShardSupervisor) watchLoop(ctx context.Context, done chan struct{}, shardID, shardDir, cfgPath string) {
	defer close(done)
	backoff := time.Second
	for {
		cmd := exec.CommandContext(ctx, s.mihomoBin, "-d", shardDir, "-f", cfgPath)
		if err := cmd.Start(); err != nil {
			if ctx.Err() != nil {
				return
			}
			if s.onDown != nil {
				s.onDown(shardID, fmt.Sprintf("mihomo %s start failed: %v", shardID, err))
			}
		} else {
			// Notify recovery once process stays alive past startup window.
			upTimer := time.AfterFunc(800*time.Millisecond, func() {
				if ctx.Err() == nil {
					s.mu.Lock()
					onUp := s.onUp
					s.mu.Unlock()
					if onUp != nil {
						onUp(shardID)
					}
				}
			})
			err := cmd.Wait()
			upTimer.Stop()
			if ctx.Err() != nil {
				return
			}
			reason := fmt.Sprintf("mihomo %s exited: %v", shardID, err)
			log.Printf("egress watchdog: %s", reason)
			if s.onDown != nil {
				s.onDown(shardID, reason)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 15*time.Second {
				backoff *= 2
			}
		}
	}
}

func (s *ShardSupervisor) StopAll() {
	s.mu.Lock()
	all := make([]*shardInstance, 0, len(s.shards))
	for id, inst := range s.shards {
		all = append(all, inst)
		delete(s.shards, id)
	}
	s.mu.Unlock()
	for _, inst := range all {
		inst.cancel()
		<-inst.done
	}
}
