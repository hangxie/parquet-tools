package meta

import (
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestSortingColumnsPreserveNullPlacementAndPrecedence(t *testing.T) {
	columns := sortingColumnMeta([]*format.SortingColumn{
		nil,
		{ColumnIdx: 2, Descending: true, NullsFirst: false},
		{ColumnIdx: 0, Descending: false, NullsFirst: true},
	})

	require.Equal(t, []sortingMeta{
		{ColumnIndex: 2, Direction: "DESC", NullsFirst: false},
		{ColumnIndex: 0, Direction: "ASC", NullsFirst: true},
	}, columns)
}

func TestKeyValueMetadata(t *testing.T) {
	value := "value"
	require.Equal(t, []keyValueMeta{
		{Key: "key"},
		{Key: "key-with-value", Value: &value},
	}, keyValueMetadata([]*format.KeyValue{
		nil,
		{Key: "key"},
		{Key: "key-with-value", Value: &value},
	}))
}

func TestEncryptionAlgorithmName(t *testing.T) {
	testCases := map[string]struct {
		algorithm *format.EncryptionAlgorithm
		expected  *string
	}{
		"absent": {},
		"gcm": {
			algorithm: &format.EncryptionAlgorithm{AES_GCM_V1: &format.AesGcmV1{}},
			expected:  new("AES_GCM_V1"),
		},
		"gcm-ctr": {
			algorithm: &format.EncryptionAlgorithm{AES_GCM_CTR_V1: &format.AesGcmCtrV1{}},
			expected:  new("AES_GCM_CTR_V1"),
		},
		"unknown": {
			algorithm: &format.EncryptionAlgorithm{},
			expected:  new("UNKNOWN"),
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, encryptionAlgorithmName(tc.algorithm))
		})
	}
}

func TestColumnOrderNames(t *testing.T) {
	testCases := map[string]struct {
		orders   []*format.ColumnOrder
		expected []string
	}{
		"absent": {
			expected: []string{},
		},
		"type-defined": {
			orders:   []*format.ColumnOrder{{TYPE_ORDER: &format.TypeDefinedOrder{}}},
			expected: []string{"TYPE_DEFINED_ORDER"},
		},
		"undefined": {
			orders:   []*format.ColumnOrder{nil, {}},
			expected: []string{"UNDEFINED", "UNDEFINED"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, columnOrderNames(tc.orders))
		})
	}
}
