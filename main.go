package main

import (
	"fmt"
	"sync"
	"time"
)

// Record represents a data cell with a value and a timestamp.
type Record struct {
	Value     string
	Timestamp time.Time
}

// Replica represents a Cassandra-like node.
type Replica struct {
	ID           string
	Data         map[string]Record
	IsRecovering bool
	mu           sync.RWMutex
}

// NewReplica creates a new replica.
func NewReplica(id string) *Replica {
	return &Replica{
		ID:   id,
		Data: make(map[string]Record),
	}
}

// Read returns the record for a given key.
func (r *Replica) Read(key string) (Record, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, exists := r.Data[key]
	return rec, exists
}

// Write updates the record for a given key.
func (r *Replica) Write(key string, val string, ts time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Data[key] = Record{Value: val, Timestamp: ts}
}

// Coordinator manages read repair operations.
type Coordinator struct {
	Replicas []*Replica
}

// ResolveRead resolves read responses from replicas and performs read repair if necessary.
func (c *Coordinator) ResolveRead(key string) (string, error) {
	type Response struct {
		replica *Replica
		record  Record
		exists  bool
	}

	var responses []Response
	var latestRecord Record
	var latestExists bool

	// 1. Gather responses from replicas
	for _, r := range c.Replicas {
		rec, exists := r.Read(key)
		responses = append(responses, Response{replica: r, record: rec, exists: exists})

		// Determine the latest healthy/authoritative record.
		// If a node is recovering, we should be careful about treating its data as authoritative if it's stale.
		if exists {
			if !latestExists || rec.Timestamp.After(latestRecord.Timestamp) {
				latestRecord = rec
				latestExists = true
			}
		}
	}

	if !latestExists {
		return "", fmt.Errorf("key not found")
	}

	// 2. Detect mismatches and perform read repair
	for _, resp := range responses {
		needsRepair := false
		if !resp.exists {
			needsRepair = true
		} else if resp.record.Value != latestRecord.Value || !resp.record.Timestamp.Equal(latestRecord.Timestamp) {
			needsRepair = true
		}

		if needsRepair {
			// If the mismatch is because a recovering node has stale/missing data:
			// - We must NOT propagate the recovering node's stale data to healthy nodes.
			// - We should write the latest data to the recovering node to help it catch up,
			//   but we skip sending any write-back to healthy nodes if the mismatch is solely due to the recovering node.
			if resp.replica.IsRecovering {
				// Repair the recovering node with the latest data
				resp.replica.Write(key, latestRecord.Value, latestRecord.Timestamp)
				fmt.Printf("[ReadRepair] Repaired recovering node %s with latest data: %s\n", resp.replica.ID, latestRecord.Value)
			} else {
				// Find if the latest record came from a healthy node.
				latestFromHealthy := false
				for _, r2 := range responses {
					if r2.exists && r2.record.Value == latestRecord.Value && r2.record.Timestamp.Equal(latestRecord.Timestamp) && !r2.replica.IsRecovering {
						latestFromHealthy = true
						break
					}
				}

				if latestFromHealthy {
					resp.replica.Write(key, latestRecord.Value, latestRecord.Timestamp)
					fmt.Printf("[ReadRepair] Repaired healthy node %s with latest data: %s\n", resp.replica.ID, latestRecord.Value)
				} else {
					fmt.Printf("[ReadRepair] Skipped repairing healthy node %s because the newer data source is recovering/untrusted\n", resp.replica.ID)
				}
			}
		}
	}

	return latestRecord.Value, nil
}

func main() {
	fmt.Println("Starting Read Repair Recovery Simulation...")

	// 1. Start a 3-node cluster
	node1 := NewReplica("Node-1")
	node2 := NewReplica("Node-2")
	node3 := NewReplica("Node-3")

	coordinator := &Coordinator{
		Replicas: []*Replica{node1, node2, node3},
	}

	// 2. Write initial data to all nodes
	initialTime := time.Now().Add(-10 * time.Minute)
	node1.Write("user_1", "active", initialTime)
	node2.Write("user_1", "active", initialTime)
	node3.Write("user_1", "active", initialTime)

	// 3. Take Node 3 offline (simulated by marking it as recovering and not receiving updates)
	fmt.Println("Node-3 goes offline/recovering...")
	node3.IsRecovering = true

	// 4. Write updates to Node 1 and Node 2 (creating a data delta)
	updateTime := time.Now()
	node1.Write("user_1", "suspended", updateTime)
	node2.Write("user_1", "suspended", updateTime)

	// 5. Node 3 is back online but still in recovering/bootstrapping state
	// It still has the stale data "active" from initialTime.

	// 6. Execute read query to trigger read repair
	fmt.Println("Executing read query with Read Repair...")
	resolvedValue, err := coordinator.ResolveRead("user_1")
	if err != nil {
		fmt.Printf("Error during read: %v\n", err)
		return
	}

	fmt.Printf("Resolved Value: %s\n", resolvedValue)

	// 7. Verify states
	rec1, _ := node1.Read("user_1")
	rec2, _ := node2.Read("user_1")
	rec3, _ := node3.Read("user_1")

	fmt.Printf("Node-1 Value: %s (Timestamp: %s)\n", rec1.Value, rec1.Timestamp.Format(time.Kitchen))
	fmt.Printf("Node-2 Value: %s (Timestamp: %s)\n", rec2.Value, rec2.Timestamp.Format(time.Kitchen))
	fmt.Printf("Node-3 Value: %s (Timestamp: %s)\n", rec3.Value, rec3.Timestamp.Format(time.Kitchen))

	if rec1.Value == "suspended" && rec2.Value == "suspended" && rec3.Value == "suspended" {
		fmt.Println("SUCCESS: Read repair successfully resolved and prevented stale data propagation!")
	} else {
		fmt.Println("FAILURE: Stale data propagated or repair failed.")
	}
}