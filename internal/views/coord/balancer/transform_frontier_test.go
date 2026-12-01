package balancer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestNativeDataViewRetainsTransformCoverage(t *testing.T) {
	shard := &ShardDataView{VChannel: "v1", GrowingTransformStartAfterTimetick: 80, CompactedTransformStartAfterTimetick: 50, Partitions: []*PartitionDataView{
		{PartitionID: 1, Segments: []*SegmentDataView{{SegmentID: 10, ManifestVersion: 3, TransformStartAfterTimetick: 70}}},
		{PartitionID: 2, Segments: []*SegmentDataView{{SegmentID: 11, ManifestVersion: 4, TransformStartAfterTimetick: 50}}},
	}}
	view := syntheticDataView(&loadmgr.LoadConfig{CollectionID: 1}, qviews.DataVersion{StreamingVersion: 2}, shard)
	require.Equal(t, uint64(50), view.Shards[0].CompactedTransformStartAfterTimetick)
	require.Equal(t, uint64(80), view.Shards[0].GrowingTransformStartAfterTimetick)
	placement := placementBuilder(1, qviews.ShardID{ReplicaID: 1, VChannel: "v1"}, qviews.DataVersion{StreamingVersion: 2}, 0, shard).
		SetAssignments(map[int64]map[int64][]int64{99: {1: {10}, 2: {11}}}).Build()
	require.Equal(t, uint64(50), placement.Meta.TransformStartAfterTimetick)
	require.Equal(t, []int64{3}, placement.QueryNode[0].Partitions[0].SegmentManifestVersions)
	require.Equal(t, []int64{4}, placement.QueryNode[0].Partitions[1].SegmentManifestVersions)
	require.Equal(t, []int64{3}, view.Shards[0].Partitions[0].SegmentManifestVersions)
	require.Equal(t, []uint64{70}, view.Shards[0].Partitions[0].SegmentTransformStartAfterTimeticks)
	require.Equal(t, []int64{4}, view.Shards[0].Partitions[1].SegmentManifestVersions)
	require.Equal(t, []uint64{50}, view.Shards[0].Partitions[1].SegmentTransformStartAfterTimeticks)
}

// syntheticDataView provides a wire-format reference for balance fixtures.
func syntheticDataView(
	cfg *loadmgr.LoadConfig,
	dv qviews.DataVersion,
	shard *ShardDataView,
) *viewpb.DataViewOfCollection {
	return &viewpb.DataViewOfCollection{
		CollectionId: cfg.CollectionID,
		DataVersion:  dv.IntoProto(),
		Shards:       []*viewpb.DataViewOfShard{shardDataViewToProto(shard)},
	}
}

// shardDataViewToProto converts a native shard snapshot back to the viewpb
// wire form, including the coverage and materialization metadata consumed by
// QueryViewAtCoordBuilder.
func shardDataViewToProto(shard *ShardDataView) *viewpb.DataViewOfShard {
	if shard == nil {
		return nil
	}
	protoShard := &viewpb.DataViewOfShard{
		Vchannel:                             shard.VChannel,
		GrowingTransformStartAfterTimetick:   shard.GrowingTransformStartAfterTimetick,
		CompactedTransformStartAfterTimetick: shard.CompactedTransformStartAfterTimetick,
		Partitions:                           make([]*viewpb.DataViewOfPartition, 0, len(shard.Partitions)),
	}
	for _, partition := range shard.Partitions {
		protoPartition := &viewpb.DataViewOfPartition{
			PartitionStatsVersion: partition.PartitionStatsVersion,
			PartitionId:           partition.PartitionID,
			SegmentIds:            make([]int64, 0, len(partition.Segments)),
		}
		for _, segment := range partition.Segments {
			protoPartition.SegmentIds = append(protoPartition.SegmentIds, segment.SegmentID)
			protoPartition.SegmentManifestVersions = append(protoPartition.SegmentManifestVersions, segment.ManifestVersion)
			protoPartition.SegmentTransformStartAfterTimeticks = append(protoPartition.SegmentTransformStartAfterTimeticks, segment.TransformStartAfterTimetick)
		}
		protoShard.Partitions = append(protoShard.Partitions, protoPartition)
	}
	return protoShard
}
