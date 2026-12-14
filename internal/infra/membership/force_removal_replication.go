package membership

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ForcedRemoval identifies the incarnation that still needs a logged removal.
type ForcedRemoval struct {
	NodeID     uint64
	InstanceID []byte
}

func pendingForceRemovalKey(nodeID uint64, instanceID []byte) []byte {
	key := removedMemberKey(nodeID, instanceID)
	key[1] = dal.SubGlobPendingForceRemoval

	return key
}

func pendingForceRemovalBounds() (lo, hi []byte) {
	return []byte{dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval},
		[]byte{dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval + 1}
}

func pendingForceRemovalNodeBounds(nodeID uint64) (lo, hi []byte) {
	lo = make([]byte, 10)
	lo[0], lo[1] = dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval
	binary.BigEndian.PutUint64(lo[2:], nodeID)
	if nodeID == ^uint64(0) {
		_, hi = pendingForceRemovalBounds()

		return lo, hi
	}
	hi = bytes.Clone(lo)
	binary.BigEndian.PutUint64(hi[2:], nodeID+1)

	return lo, hi
}

func (p *PeerStore) PendingForceRemovals() ([]ForcedRemoval, error) {
	lo, hi := pendingForceRemovalBounds()
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return nil, err
	}
	defer func() { _ = handle.Close() }()
	iter, err := handle.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var pending []ForcedRemoval
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != removedMemberKeyLen {
			return nil, fmt.Errorf("invariant: invalid pending force-removal key length %d", len(key))
		}
		pending = append(pending, ForcedRemoval{NodeID: binary.BigEndian.Uint64(key[2:10]), InstanceID: bytes.Clone(key[10:])})
	}

	return pending, iter.Error()
}

func (p *PeerStore) HasPendingForceRemoval(nodeID uint64, instanceID []byte) (bool, error) {
	if err := ValidateInstanceID(instanceID); err != nil {
		return false, err
	}
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, err
	}
	defer func() { _ = handle.Close() }()
	_, closer, err := handle.Get(pendingForceRemovalKey(nodeID, instanceID))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return true, closer.Close()
}

func (p *PeerStore) HasPendingForceRemovalForNode(nodeID uint64) (bool, error) {
	lo, hi := pendingForceRemovalNodeBounds(nodeID)
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, err
	}
	defer func() { _ = handle.Close() }()
	iter, err := handle.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return false, err
	}
	defer func() { _ = iter.Close() }()

	return iter.First(), iter.Error()
}
