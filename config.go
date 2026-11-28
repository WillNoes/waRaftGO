package waraft

import (
	"fmt"
	"sort"
)

// ConfigVersion is the latest cluster configuration format.
const ConfigVersion = 1

// Config is a cluster configuration.
//
//   - Membership is the set of voting members. Quorums (for commits and
//     elections) are computed over Membership only.
//   - Participants receive replicated log entries. Every member is a
//     participant; a participant that is not a member is a non-voting learner.
//   - Witnesses are participants that receive stubbed log entries and keep no
//     application state; a witness member votes but never leads.
type Config struct {
	Version      int
	Participants []Identity
	Membership   []Identity
	Witnesses    []Identity
}

// MakeConfig builds a configuration with the given voting members and
// (voting) witnesses.
func MakeConfig(members []Identity, witnesses ...Identity) Config {
	return MakeConfigWithParticipants(nil, members, witnesses)
}

// MakeConfigWithParticipants builds a configuration with explicit
// participants. Members and witnesses are always added as participants.
func MakeConfigWithParticipants(participants, members, witnesses []Identity) Config {
	c := Config{
		Version:      ConfigVersion,
		Participants: union(participants, members, witnesses),
		Membership:   union(members, witnesses),
		Witnesses:    union(witnesses),
	}
	return c
}

func (c Config) String() string {
	return fmt.Sprintf("config{members=%v participants=%v witnesses=%v}", c.Membership, c.Participants, c.Witnesses)
}

// Clone returns a deep copy.
func (c Config) Clone() Config {
	return Config{
		Version:      c.Version,
		Participants: append([]Identity(nil), c.Participants...),
		Membership:   append([]Identity(nil), c.Membership...),
		Witnesses:    append([]Identity(nil), c.Witnesses...),
	}
}

// HasMembership reports whether the configuration has any voting members.
func (c Config) HasMembership() bool { return len(c.Membership) > 0 }

// ParticipantList returns participants (falling back to members).
func (c Config) ParticipantList() []Identity {
	if len(c.Participants) > 0 {
		return c.Participants
	}
	return c.Membership
}

// IsMember reports whether id is a voting member.
func (c Config) IsMember(id Identity) bool { return contains(c.Membership, id) }

// IsWitness reports whether id is a witness (member or participant).
func (c Config) IsWitness(id Identity) bool { return contains(c.Witnesses, id) }

// IsParticipant reports whether id receives replicated entries.
func (c Config) IsParticipant(id Identity) bool { return contains(c.ParticipantList(), id) }

// IsDataReplica reports whether id is a participant that holds data.
func (c Config) IsDataReplica(id Identity) bool { return c.IsParticipant(id) && !c.IsWitness(id) }

// FullMembers returns voting members that are not witnesses.
func (c Config) FullMembers() []Identity {
	var out []Identity
	for _, m := range c.Membership {
		if !c.IsWitness(m) {
			out = append(out, m)
		}
	}
	return out
}

func (c Config) isSingleMember(id Identity) bool {
	return len(c.Membership) == 1 && c.Membership[0] == id && !c.IsWitness(id)
}

// ConfigAction is a single-step change to a cluster configuration.
type ConfigAction struct {
	Kind ConfigActionKind
	Peer Identity
}

// ConfigActionKind enumerates configuration changes.
type ConfigActionKind int

const (
	// ActionRefresh re-commits the current configuration (upgrading format).
	ActionRefresh ConfigActionKind = iota
	// ActionAdd adds a voting member.
	ActionAdd
	// ActionAddWitness adds a voting witness member.
	ActionAddWitness
	// ActionAddParticipant adds a non-voting participant.
	ActionAddParticipant
	// ActionAddWitnessParticipant adds a non-voting witness participant.
	ActionAddWitnessParticipant
	// ActionPromoteParticipantIfReady promotes a caught-up participant to a member.
	ActionPromoteParticipantIfReady
	// ActionRemove removes a member or participant entirely.
	ActionRemove
	// ActionRemoveWitness removes a witness entirely.
	ActionRemoveWitness
	// ActionRemoveMembership demotes a member to a non-voting participant.
	ActionRemoveMembership
	// ActionDemoteToWitness turns a member/participant into a witness.
	ActionDemoteToWitness
)

func (k ConfigActionKind) String() string {
	return [...]string{"refresh", "add", "add_witness", "add_participant", "add_witness_participant",
		"promote_participant_if_ready", "remove", "remove_witness", "remove_membership", "demote_to_witness"}[k]
}

// applyAction computes the configuration resulting from an action. ready
// reports whether the peer is caught up (used by promote-if-ready).
func (c Config) applyAction(a ConfigAction, self Identity, ready bool) (Config, error) {
	if a.Kind == ActionRefresh {
		return c.Clone(), nil
	}
	if !c.HasMembership() {
		return Config{}, ErrInvalidConfig
	}
	p := a.Peer
	isSelf := p == self
	isMember := c.IsMember(p)
	isWitness := c.IsWitness(p)
	isParticipant := c.IsParticipant(p)
	n := c.Clone()
	n.Version = ConfigVersion
	n.Participants = c.ParticipantList()
	switch a.Kind {
	case ActionAdd:
		switch {
		case isMember:
			return Config{}, ErrAlreadyMember
		case isWitness:
			return Config{}, ErrAlreadyWitness
		}
		n.Participants = union(n.Participants, []Identity{p})
		n.Membership = union(n.Membership, []Identity{p})
	case ActionAddWitness:
		switch {
		case isMember && isWitness:
			return Config{}, ErrAlreadyWitness
		case isMember:
			return Config{}, ErrAlreadyMember
		case isParticipant && !isWitness:
			return Config{}, ErrNotWitness
		}
		n.Participants = union(n.Participants, []Identity{p})
		n.Membership = union(n.Membership, []Identity{p})
		n.Witnesses = union(n.Witnesses, []Identity{p})
	case ActionAddParticipant, ActionAddWitnessParticipant:
		switch {
		case isMember:
			return Config{}, ErrAlreadyMember
		case isWitness:
			return Config{}, ErrAlreadyWitness
		case isParticipant:
			return Config{}, ErrAlreadyParticip
		}
		n.Participants = union(n.Participants, []Identity{p})
		if a.Kind == ActionAddWitnessParticipant {
			n.Witnesses = union(n.Witnesses, []Identity{p})
		}
	case ActionPromoteParticipantIfReady:
		switch {
		case isMember:
			return Config{}, ErrAlreadyMember
		case !isParticipant:
			return Config{}, ErrNotParticipant
		case !ready:
			return Config{}, ErrNotReady
		}
		n.Membership = union(n.Membership, []Identity{p})
	case ActionRemove, ActionRemoveWitness:
		switch {
		case isSelf:
			return Config{}, ErrCannotRemoveSelf
		case a.Kind == ActionRemove && !isParticipant:
			return Config{}, ErrNotParticipant
		case a.Kind == ActionRemoveWitness && !isWitness:
			return Config{}, ErrNotWitness
		}
		n.Participants = without(n.Participants, p)
		n.Membership = without(n.Membership, p)
		n.Witnesses = without(n.Witnesses, p)
	case ActionRemoveMembership:
		switch {
		case isSelf:
			return Config{}, ErrCannotRemoveSelf
		case !isMember:
			return Config{}, ErrNotMember
		}
		n.Membership = without(n.Membership, p)
	case ActionDemoteToWitness:
		switch {
		case isSelf:
			return Config{}, ErrCannotDemoteSelf
		case !isParticipant:
			return Config{}, ErrNotParticipant
		case isWitness:
			return Config{}, ErrAlreadyWitness
		}
		n.Witnesses = union(n.Witnesses, []Identity{p})
	default:
		return Config{}, fmt.Errorf("waraft: unknown config action %d", a.Kind)
	}
	return n, nil
}

// --- quorum helpers --------------------------------------------------------

// computeQuorum returns the largest value that a majority of the total have
// reached, given the known values. ok is false when fewer than a majority of
// values are known.
func computeQuorum(values []int64, total int) (int64, bool) {
	if len(values)*2 <= total {
		return 0, false
	}
	s := append([]int64(nil), values...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[len(s)-total/2-1], true
}

// memberQuorum computes the quorum of a node-keyed map over the voting
// members of the configuration.
func memberQuorum(m map[string]int64, c Config) (int64, bool) {
	if !c.HasMembership() {
		return 0, false
	}
	var vals []int64
	for _, id := range c.Membership {
		if v, ok := m[id.Node]; ok {
			vals = append(vals, v)
		}
	}
	return computeQuorum(vals, len(c.Membership))
}

// memberMajority looks for a boolean outcome held by a majority of members.
func memberMajority(m map[string]bool, c Config) (outcome bool, found bool) {
	if !c.HasMembership() {
		return false, false
	}
	threshold := len(c.Membership)/2 + 1
	yes, no := 0, 0
	for _, id := range c.Membership {
		v, ok := m[id.Node]
		if !ok {
			continue
		}
		if v {
			yes++
		} else {
			no++
		}
	}
	switch {
	case yes >= threshold:
		return true, true
	case no >= threshold:
		return false, true
	}
	return false, false
}

// --- slice helpers ---------------------------------------------------------

func contains(ids []Identity, id Identity) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func union(lists ...[]Identity) []Identity {
	var out []Identity
	for _, l := range lists {
		for _, id := range l {
			if !contains(out, id) {
				out = append(out, id)
			}
		}
	}
	sortIdentities(out)
	return out
}

func without(ids []Identity, id Identity) []Identity {
	var out []Identity
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}
