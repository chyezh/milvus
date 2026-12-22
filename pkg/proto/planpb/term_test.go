package planpb

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPackedTermWire(t *testing.T) {
	values := []int64{math.MinInt64, -1, 0, 127, 128, math.MaxInt64}
	term := &TermExpr{Int64Values: values, IsSortedUnique: true}
	data, err := proto.Marshal(term)
	require.NoError(t, err)
	require.Equal(t, byte(5<<3|2), data[0])
	decoded := &TermExpr{}
	require.NoError(t, proto.Unmarshal(data, decoded))
	require.Equal(t, values, decoded.PackedValues())
	require.Equal(t, len(values), decoded.ValueCount())
	require.True(t, decoded.IsSortedUnique)
	for i, v := range decoded.GenericValues() {
		require.Equal(t, values[i], v.GetInt64Val())
	}
	decoded.Values = Int64Literals([]int64{11})
	require.Nil(t, decoded.PackedValues())
	require.Equal(t, 1, decoded.ValueCount())
	require.Equal(t, int64(11), decoded.GenericValues()[0].GetInt64Val())
	require.Zero(t, (&TermExpr{}).ValueCount())
}
