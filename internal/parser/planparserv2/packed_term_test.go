package planparserv2

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPackedTerm(t *testing.T) {
	cfg := paramtable.Get()
	item := &cfg.ProxyCfg.EnablePackedTermExpr
	old := item.GetValue()
	t.Cleanup(func() { require.NoError(t, cfg.Save(item.Key, old)) })
	require.Equal(t, "false", item.DefaultValue)
	h := newTestSchemaHelper(t)
	parse := func(s string, vals []int64) *planpb.Expr {
		t.Helper()
		var params map[string]*schemapb.TemplateValue
		if vals != nil {
			params = map[string]*schemapb.TemplateValue{"ids": generateTemplateValue(schemapb.DataType_Array, generateTemplateArrayValue(schemapb.DataType_Int64, vals))}
		}
		e, err := ParseExpr(h, s, params)
		require.NoError(t, err, s)
		return e
	}
	ints := []int64{3, -1, 3, 0}
	pk := &schemapb.FieldSchema{DataType: schemapb.DataType_Int64, FieldID: 100}
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ints}}}
	for _, enabled := range []bool{false, true, false, true} {
		require.NoError(t, cfg.Save(item.Key, strconv.FormatBool(enabled)))
		for _, col := range []string{"Int8Field", "Int16Field", "Int32Field", "Int64Field", "ArrayField[0]"} {
			for _, e := range []*planpb.Expr{parse(col+" in [3,-1,3,0]", nil), parse(col+" in {ids}", ints), parse(col+" not in {ids}", ints).GetUnaryExpr().GetChild()} {
				term := e.GetTermExpr()
				require.NotNil(t, term, col)
				require.Equal(t, enabled, term.GetIsSortedUnique())
				if enabled {
					require.Nil(t, term.Values)
					require.Equal(t, []int64{-1, 0, 3}, term.Int64Values)
				} else {
					require.Len(t, term.Values, 3)
					require.Nil(t, term.Int64Values)
				}
				require.Equal(t, []any{int64(-1), int64(0), int64(3)}, (&ShowExprVisitor{}).VisitTermExpr(term).(map[string]any)["terms"])
			}
		}
		query := CreateRequeryPlan(pk, ids).GetQuery()
		require.Equal(t, int64(4), query.GetLimit())
		require.Equal(t, enabled, query.GetPredicates().GetTermExpr().GetIsSortedUnique())
	}
	require.Equal(t, []int64{3, -1, 3, 0}, ints)
	for _, s := range []string{"JSONField[\"x\"] in [1,2]", "FloatField in [1,2]", "DoubleField in [1,2]", "VarCharField in ['a','b']", "BoolField in [true,false]", "ArrayField in [[1],[2]]", "Int8Field in []", "Int8Field in [1,1]"} {
		walkExpr(parse(s, nil), func(e *planpb.Expr) bool { require.Empty(t, e.GetTermExpr().GetInt64Values(), s); return false })
	}
	for _, n := range []int{500, 1500, 5000} {
		vals := make([]int64, n)
		parts := make([]string, n)
		for i := range vals {
			vals[i] = int64(n - i)
			parts[i] = fmt.Sprint(vals[i])
		}
		a := parse("Int64Field in {ids}", vals)
		b := parse("Int64Field in ["+strings.Join(parts, ",")+"]", nil)
		slices.Reverse(vals)
		require.Equal(t, vals, a.GetTermExpr().Int64Values)
		require.Equal(t, vals, b.GetTermExpr().Int64Values)
	}
	extremes := []int64{math.MinInt64, math.MinInt32 - 1, math.MinInt16 - 1, -129, -128, 127, 128, math.MaxInt16 + 1, math.MaxInt32 + 1, math.MaxInt64}
	for _, col := range []string{"Int8Field", "Int16Field", "Int32Field", "Int64Field"} {
		require.Equal(t, extremes, parse(col+" in {ids}", extremes).GetTermExpr().GetInt64Values())
	}
	e := parse("Int64Field in {ids} and Int64Field not in [0,1]", ints)
	require.Equal(t, []int64{-1, 3}, e.GetTermExpr().GetInt64Values())
	left := parse("Int64Field in {ids}", ints)
	right := parse("Int64Field in [0,3,9]", nil)
	merged := rewriter.RewriteExprWithConfig(&planpb.Expr{Expr: &planpb.Expr_BinaryExpr{BinaryExpr: &planpb.BinaryExpr{Op: planpb.BinaryExpr_LogicalAnd, Left: left, Right: right}}}, true)
	require.True(t, proto.Equal(&planpb.Array{Array: merged.GetTermExpr().GenericValues()}, &planpb.Array{Array: []*planpb.GenericValue{NewInt(0), NewInt(3)}}))
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Predicates: parse("Int64Field in {ids}", []int64{88888888, 12345678})}}}
	before := proto.Clone(plan)
	log := RedactPlanForLog(plan).String()
	require.NotContains(t, log, "88888888")
	require.Contains(t, log, "template ids elided, 2 values")
	require.True(t, proto.Equal(before, plan))
}

func TestPackedTermFill(t *testing.T) {
	cfg := paramtable.Get()
	key := cfg.ProxyCfg.EnablePackedTermExpr.Key
	require.NoError(t, cfg.Save(key, "true"))
	t.Cleanup(func() { cfg.Reset(key) })
	term := &planpb.TermExpr{ColumnInfo: &planpb.ColumnInfo{DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, IsElementLevel: true}, TemplateVariableName: "ids"}
	params := map[string]*planpb.GenericValue{"ids": {Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{Array: []*planpb.GenericValue{NewInt(9), NewInt(1), NewInt(9)}}}}}
	require.Error(t, FillTermExpressionValue(term, nil))
	require.NoError(t, FillTermExpressionValue(term, params))
	require.Equal(t, []int64{1, 9}, term.Int64Values)
	term.IsInField = true
	require.NoError(t, FillTermExpressionValue(term, params))
	require.Empty(t, term.Int64Values)
	require.Len(t, term.Values, 3)
}
