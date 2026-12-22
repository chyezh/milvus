package planpb

// PackedValues returns the active integer list. Legacy values take precedence
// when both encodings are present, matching segcore.
func (term *TermExpr) PackedValues() []int64 {
	if len(term.GetValues()) != 0 {
		return nil
	}
	return term.GetInt64Values()
}

func (term *TermExpr) ValueCount() int {
	if n := len(term.GetValues()); n > 0 {
		return n
	}
	return len(term.GetInt64Values())
}

// GenericValues adapts integer lists for consumers that require typed
// literals. As in segcore, legacy values take precedence on mixed input.
func (term *TermExpr) GenericValues() []*GenericValue {
	if len(term.GetValues()) != 0 || len(term.GetInt64Values()) == 0 {
		return term.GetValues()
	}
	return Int64Literals(term.GetInt64Values())
}

// Int64Literals allocates backing arrays in bulk for the generic rewrite rules.
func Int64Literals(values []int64) []*GenericValue {
	result := make([]*GenericValue, len(values))
	literals := make([]GenericValue, len(values))
	ints := make([]GenericValue_Int64Val, len(values))
	for i, v := range values {
		ints[i].Int64Val = v
		literals[i].Val = &ints[i]
		result[i] = &literals[i]
	}
	return result
}
