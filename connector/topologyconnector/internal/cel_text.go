package internal

import (
	"strconv"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/env"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

// celStdLib is the standard library with string() writing timestamps in UTC, as the platform's cel-java does: it keeps
// only the instant, where cel-go also keeps the offset of a parsed timestamp.
func celStdLib() []cel.EnvOption {
	subset := env.NewLibrarySubset().AddExcludedFunctions(
		env.NewFunction("string", env.NewOverload("timestamp_to_string", nil, nil)))
	return []cel.EnvOption{
		cel.StdLib(cel.StdLibSubset(subset)),
		cel.Function("string", cel.Overload("sts_timestamp_to_string", []*cel.Type{cel.TimestampType}, cel.StringType,
			cel.UnaryBinding(func(value ref.Val) ref.Val {
				timestamp, ok := value.(types.Timestamp)
				if !ok {
					return types.MaybeNoSuchOverloadErr(value)
				}
				return types.String(timestampText(timestamp.Time))
			}))),
	}
}

func timestampText(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func durationText(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "s"
}
