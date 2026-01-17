package core

import (
	"math"
	"sort"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
)

type op int8

const (
	unknow = op(0)
	sum    = op(1)
	mean   = op(2)
	min    = op(3)
	max    = op(4)
	_sort  = op(5)
)

func GetOp(o string) op {
	switch o {
	case "sum":
		return sum
	case "mean":
		return mean
	case "min":
		return min
	case "max":
		return max
	case "sort":
		return _sort
	default:
		return unknow
	}
}

func (o op) String() string {
	switch o {
	case sum:
		return "sum"
	case mean:
		return "mean"
	case min:
		return "min"
	case max:
		return "max"
	case _sort:
		return "sort"
	default:
		return "sum"
	}
}

func compute(o op, records []arrow.Record) []int64 {
	if len(records) <= 0 {
		return []int64{}
	}

	switch o {
	case sum:
		return []int64{sumCalculator(records)}
	case mean:
		return []int64{meanCalculator(records)}
	case min:
		return []int64{minCalculator(records)}
	case max:
		return []int64{maxCalculator(records)}
	case _sort:
		return sortCalculator(records)
	default:
		return []int64{}
	}
}

func sumCalculator(records []arrow.Record) int64 {
	// time.Sleep(5 * time.Millisecond)
	var sum int64
	for _, record := range records {
		if record.NumCols() != 1 {
			panic("Expected record with exactly one column")
		}

		col := record.Column(0)
		switch arr := col.(type) {
		case *array.Int32:
			for i := 0; i < arr.Len(); i++ {
				sum += int64(arr.Value(i))
			}
		case *array.Int64:
			for i := 0; i < arr.Len(); i++ {
				sum += arr.Value(i)
			}
		default:
			panic("Unsupported integer type")
		}
		return sum
	}
	return sum
}

func meanCalculator(records []arrow.Record) int64 {
	// time.Sleep(5 * time.Millisecond)
	if len(records) == 0 {
		return 0
	}
	sum := sumCalculator(records)
	rows := int64(0)
	for _, record := range records {
		rows += record.NumRows()
	}
	return sum / rows
}

func minCalculator(records []arrow.Record) int64 {
	// time.Sleep(15 * time.Millisecond)
	var min int64 = math.MaxInt64
	for _, record := range records {
		if record.NumCols() != 1 {
			panic("Expected record with exactly one column")
		}

		col := record.Column(0)
		switch arr := col.(type) {
		case *array.Int32:
			for i := 0; i < arr.Len(); i++ {
				if int64(arr.Value(i)) < min {
					min = int64(arr.Value(i))
				}
			}
		case *array.Int64:
			for i := 0; i < arr.Len(); i++ {
				if arr.Value(i) < min {
					min = arr.Value(i)
				}
			}
		default:
			panic("Unsupported integer type")
		}
		return min
	}
	return min
}

func maxCalculator(records []arrow.Record) int64 {
	// time.Sleep(15 * time.Millisecond)
	var max int64 = math.MinInt64
	for _, record := range records {
		if record.NumCols() != 1 {
			panic("Expected record with exactly one column")
		}

		col := record.Column(0)
		switch arr := col.(type) {
		case *array.Int32:
			for i := 0; i < arr.Len(); i++ {
				if int64(arr.Value(i)) > max {
					max = int64(arr.Value(i))
				}
			}
		case *array.Int64:
			for i := 0; i < arr.Len(); i++ {
				if arr.Value(i) > max {
					max = arr.Value(i)
				}
			}
		default:
			panic("Unsupported integer type")
		}
		return max
	}
	return max
}

func sortCalculator(records []arrow.Record) []int64 {
	var sortedData []int64
	for _, record := range records {
		col := record.Column(0)
		switch col.(type) {
		case *array.Int32:
			intCol := col.(*array.Int64)
			for i := 0; i < intCol.Len(); i++ {
				if !intCol.IsNull(i) {
					sortedData = append(sortedData, intCol.Value(i))
				}
			}
		case *array.Int64:
			intCol := col.(*array.Int64)
			for i := 0; i < intCol.Len(); i++ {
				if !intCol.IsNull(i) {
					sortedData = append(sortedData, intCol.Value(i))
				}
			}
		}

	}

	// 对整数数据进行排序
	sort.Slice(sortedData, func(i, j int) bool {
		return sortedData[i] < sortedData[j]
	})
	return sortedData
}
