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
		0x1a, 0x05, 0x0a, 0x01, 0x06, 0x10, 0x01, // preparation_read_journal = 3, reads = 1, outcome = 2
	}
	expected := &OrderTechnical{
		CoverageBits:           []byte{1},
		PreloadUnavailable:     true,
		PreparationReadJournal: &PreparationReadJournal{Reads: [][]byte{{6}}, Outcome: PreparationReadJournal_REPLAN},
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
