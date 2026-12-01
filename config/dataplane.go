package config

import "fmt"

// Data plane dissemination for the normal case: the Prepare and Commit votes.
//
//   - "all_to_all" (default, also when the block is absent): PBFT. Every replica
//     broadcasts its Prepare and its Commit, and each node counts the votes itself.
//   - "linear": Replicas send their
//     Prepare and Commit only to the leader.
//
// Only the votes change. The PrePrepare, ViewChange/NewView, checkpoints, the
// coordination plane, election messages and client replies are the same in both modes.
const (
	DataPlaneAllToAll = "all_to_all"
	DataPlaneLinear   = "linear"
)

type DataPlaneConfig struct {
	// Mode is "all_to_all" or "linear"; empty means "all_to_all".
	Mode string `json:"mode"`
}

// DataPlaneLinear reports whether the normal case runs linear (collector-based).
func (c *Config) DataPlaneLinear() bool {
	return c.DataPlane.Mode == DataPlaneLinear
}

// DataPlaneModeName is the mode as logged: "all_to_all" when unset.
func (c *Config) DataPlaneModeName() string {
	if c.DataPlaneLinear() {
		return DataPlaneLinear
	}
	return DataPlaneAllToAll
}

func (c *Config) ValidateDataPlane() error {
	switch c.DataPlane.Mode {
	case "", DataPlaneAllToAll, DataPlaneLinear:
		return nil
	default:
		return fmt.Errorf("data_plane.mode must be %q or %q, got %q", DataPlaneAllToAll, DataPlaneLinear, c.DataPlane.Mode)
	}
}
