//nolint:testpackage
package internal

import (
	"testing"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStringKeyedMap(t *testing.T) {
	adapter := types.DefaultTypeAdapter
	stringKeyed := []ref.Val{
		adapter.NativeToValue(map[string]any{"a": 1}),
		adapter.NativeToValue(map[string]string{"a": "b"}),
		adapter.NativeToValue(map[string][]string{"a": {"b"}}),
		adapter.NativeToValue(map[ref.Val]ref.Val{types.String("a"): types.Int(1)}),
	}
	for _, m := range stringKeyed {
		_, errVal := stringKeyedMap("pick", m)
		assert.Nil(t, errVal, "%T", m.Value())
	}

	_, errVal := stringKeyedMap("pick", adapter.NativeToValue(map[ref.Val]ref.Val{
		types.String("a"): types.Int(1), types.Int(1): types.Int(2),
	}))
	require.NotNil(t, errVal)
	assert.True(t, types.IsError(errVal))
}
