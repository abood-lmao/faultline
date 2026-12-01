package sim

import (
	"fmt"
	"strings"

	"github.com/abood-lmao/faultline/internal/node"
	"github.com/abood-lmao/faultline/internal/raft"
)

// Canary is a deliberately injected bug. The simulator is only trusted if
// it finds every one of them.
type Canary struct {
	Name string
	Desc string
	Bugs node.Bugs
	// Nodes fixes the cluster size when the seed's choice cannot exhibit
	// the bug. Zero keeps the size ParamsFor picks.
	Nodes int
	// MaxMsg, if non-zero, fixes how many entries one AppendEntries carries.
	MaxMsg int
	// MaxDelay, if non-zero, fixes the cap on one-way delay.
	MaxDelay int64
	// Drop, if set, fixes the independent message drop rate.
	Drop *float64
	// Scenario, if set, runs that schedule instead of the random swarm.
	Scenario string
}

// Canaries lists the injected bugs, in the order docs/testing.md reports them.
var Canaries = []Canary{
	{
		Name: "skip-persist-vote",
		Desc: "grant a vote without recording votedFor, as if the vote was never written to disk",
		Bugs: node.Bugs{Bugs: raft.Bugs{SkipPersistVote: true}},
	},
	{
		Name: "commit-old-term",
		Desc: "commit an entry from an earlier term once it is on a majority (paper Figure 8)",
		Bugs: node.Bugs{Bugs: raft.Bugs{CommitOldTerm: true}},
		// Random schedules close this window before a conflicting server
		// can be elected: the leader's no-op goes out immediately and a
		// heartbeat resets election timers. The canary runs the paper's
		// Figure 8 schedule instead, on the same node and log code.
		Scenario: "figure8",
		Nodes:    5,
	},
	{
		Name: "accept-stale-responses",
		Desc: "count vote and append responses from earlier terms as current",
		Bugs: node.Bugs{Bugs: raft.Bugs{AcceptStaleResponses: true}},
	},
	{
		Name: "apply-before-sync",
		Desc: "send, apply, and acknowledge before the log write is fsynced",
		Bugs: node.Bugs{ApplyBeforeSync: true},
	},
}

// CanaryByName finds a canary. The empty name and "none" are the correct
// algorithm.
func CanaryByName(name string) (Canary, error) {
	if name == "" || name == "none" {
		return Canary{Name: "none"}, nil
	}
	var names []string
	for _, c := range Canaries {
		if c.Name == name {
			return c, nil
		}
		names = append(names, c.Name)
	}
	return Canary{}, fmt.Errorf("unknown bug %q (known: %s)", name, strings.Join(names, ", "))
}
