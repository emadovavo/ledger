package raftcmdpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestOrderTechnicalRC7WireLayout(t *testing.T) {
	t.Parallel()

	wire := []byte{
		0x0a, 0x01, 0x01, // coverage_bits = 1
		0x10, 0x01, // preload_unavailable = 2
		0x1a, 0x01, 0x03, // revert_target_digest = 3
		0x22, 0x01, 0x04, // input_checkpoints = 4
		0x28, 0x01, // numscript_planning_failed = 5
		0x32, 0x03, 0x0a, 0x01, 0x06, // preparation_read_journal = 6, reads = 1
	}
	expected := &OrderTechnical{
		CoverageBits:            []byte{1},
		PreloadUnavailable:      true,
		RevertTargetDigest:      []byte{3},
		InputCheckpoints:        [][]byte{{4}},
		NumscriptPlanningFailed: true,
		PreparationReadJournal:  &PreparationReadJournal{Reads: [][]byte{{6}}},
	}
	standard := &OrderTechnical{}
	require.NoError(t, proto.Unmarshal(wire, standard))
	require.True(t, proto.Equal(expected, standard))
	fast := &OrderTechnical{}
	require.NoError(t, fast.UnmarshalVT(wire))
	require.True(t, proto.Equal(expected, fast))
	encoded, err := expected.MarshalVT()
	require.NoError(t, err)
	require.Equal(t, wire, encoded)
}
