package logfields

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
)

type Attributes struct {
	Strings map[string]string
	Ints    map[string]int64
	Doubles map[string]float64
	Bools   map[string]bool
	Other   map[string]string
}

func EncodeAttributes(attrs pcommon.Map) (Attributes, error) {
	result := Attributes{
		Strings: make(map[string]string),
		Ints:    make(map[string]int64),
		Doubles: make(map[string]float64),
		Bools:   make(map[string]bool),
		Other:   make(map[string]string),
	}
	seen := make(map[string]struct{}, attrs.Len())
	var err error
	attrs.Range(func(key string, value pcommon.Value) bool {
		if _, exists := seen[key]; exists {
			err = fmt.Errorf("duplicate attribute key %q", key)
			return false
		}
		seen[key] = struct{}{}
		switch value.Type() {
		case pcommon.ValueTypeStr:
			result.Strings[key] = value.Str()
		case pcommon.ValueTypeInt:
			result.Ints[key] = value.Int()
		case pcommon.ValueTypeDouble:
			result.Doubles[key] = value.Double()
		case pcommon.ValueTypeBool:
			result.Bools[key] = value.Bool()
		default:
			result.Other[key], err = EncodeAnyValue(value)
		}
		return err == nil
	})
	return result, err
}

func EncodeAnyValue(value pcommon.Value) (string, error) {
	var encoded strings.Builder
	encoded.Grow(logAnyValueSize(value))
	if err := writeLogAnyValue(&encoded, value); err != nil {
		return "", err
	}
	return encoded.String(), nil
}

// Escaping can grow strings beyond this capacity hint.
func logAnyValueSize(value pcommon.Value) int {
	switch value.Type() {
	case pcommon.ValueTypeEmpty:
		return 2
	case pcommon.ValueTypeStr:
		return len(`{"stringValue":""}`) + len(value.Str())
	case pcommon.ValueTypeInt:
		return len(`{"intValue":""}`) + 20
	case pcommon.ValueTypeDouble:
		return len(`{"doubleValue":}`) + 24
	case pcommon.ValueTypeBool:
		return len(`{"boolValue":false}`)
	case pcommon.ValueTypeBytes:
		return len(`{"bytesValue":""}`) + base64.StdEncoding.EncodedLen(value.Bytes().Len())
	case pcommon.ValueTypeSlice:
		size := len(`{"arrayValue":{"values":[]}}`)
		values := value.Slice()
		for i := 0; i < values.Len(); i++ {
			size += logAnyValueSize(values.At(i)) + 1
		}
		return size
	case pcommon.ValueTypeMap:
		size := len(`{"kvlistValue":{"values":[]}}`)
		value.Map().Range(func(key string, nested pcommon.Value) bool {
			size += len(`{"key":"","value":},`) + len(key) + logAnyValueSize(nested)
			return true
		})
		return size
	default:
		return 2
	}
}

func writeLogAnyValue(encoded *strings.Builder, value pcommon.Value) error {
	switch value.Type() {
	case pcommon.ValueTypeEmpty:
		encoded.WriteString("{}")
	case pcommon.ValueTypeStr:
		encoded.WriteString(`{"stringValue":`)
		writeLogJSONString(encoded, value.Str())
		encoded.WriteByte('}')
	case pcommon.ValueTypeInt:
		encoded.WriteString(`{"intValue":"`)
		var number [20]byte
		encoded.Write(strconv.AppendInt(number[:0], value.Int(), 10))
		encoded.WriteString(`"}`)
	case pcommon.ValueTypeDouble:
		encoded.WriteString(`{"doubleValue":`)
		switch {
		case math.IsNaN(value.Double()):
			encoded.WriteString(`"NaN"`)
		case math.IsInf(value.Double(), 1):
			encoded.WriteString(`"Infinity"`)
		case math.IsInf(value.Double(), -1):
			encoded.WriteString(`"-Infinity"`)
		default:
			number, err := json.Marshal(value.Double())
			if err != nil {
				return fmt.Errorf("encode OTLP double: %w", err)
			}
			encoded.Write(number)
		}
		encoded.WriteByte('}')
	case pcommon.ValueTypeBool:
		encoded.WriteString(`{"boolValue":`)
		if value.Bool() {
			encoded.WriteString("true")
		} else {
			encoded.WriteString("false")
		}
		encoded.WriteByte('}')
	case pcommon.ValueTypeBytes:
		encoded.WriteString(`{"bytesValue":"`)
		encoded.WriteString(base64.StdEncoding.EncodeToString(value.Bytes().AsRaw()))
		encoded.WriteString(`"}`)
	case pcommon.ValueTypeSlice:
		encoded.WriteString(`{"arrayValue":{"values":[`)
		values := value.Slice()
		for i := 0; i < values.Len(); i++ {
			if i > 0 {
				encoded.WriteByte(',')
			}
			if err := writeLogAnyValue(encoded, values.At(i)); err != nil {
				return err
			}
		}
		encoded.WriteString("]}}")
	case pcommon.ValueTypeMap:
		encoded.WriteString(`{"kvlistValue":{"values":[`)
		first := true
		var err error
		value.Map().Range(func(key string, nested pcommon.Value) bool {
			if !first {
				encoded.WriteByte(',')
			}
			first = false
			encoded.WriteString(`{"key":`)
			writeLogJSONString(encoded, key)
			encoded.WriteString(`,"value":`)
			err = writeLogAnyValue(encoded, nested)
			encoded.WriteByte('}')
			return err == nil
		})
		if err != nil {
			return err
		}
		encoded.WriteString("]}}")
	default:
		return fmt.Errorf("unsupported OTLP value type %v", value.Type())
	}
	return nil
}

func writeLogJSONString(encoded *strings.Builder, value string) {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			//nolint:errchkjson // Marshaling a string cannot fail.
			escaped, _ := json.Marshal(value)
			encoded.Write(escaped)
			return
		}
	}
	encoded.WriteByte('"')
	encoded.WriteString(value)
	encoded.WriteByte('"')
}

func ResourceRef(attrs pcommon.Map, encoded Attributes) uuid.UUID {
	return ResourceRefInDomain(attrs, encoded, "otel.logs.resource.v1")
}

// ResourceRefInDomain keeps otherwise identical resources distinct across signal formats.
func ResourceRefInDomain(attrs pcommon.Map, encoded Attributes, domain string) uuid.UUID {
	var keyBuffer [16]string
	keys := keyBuffer[:0]
	attrs.Range(func(key string, _ pcommon.Value) bool {
		keys = append(keys, key)
		return true
	})
	slices.Sort(keys)
	data := make([]byte, 0, 1024)
	data = append(data, domain...)
	for _, key := range keys {
		value, _ := attrs.Get(key)
		data = binary.LittleEndian.AppendUint64(data, uint64(len(key)))
		data = append(data, key...)
		data = appendLogResourceField(data, value.Type().String())
		switch value.Type() {
		case pcommon.ValueTypeStr:
			data = appendLogResourceField(data, value.Str())
		case pcommon.ValueTypeInt:
			data = strconv.AppendInt(data, value.Int(), 10)
			data = append(data, 0)
		case pcommon.ValueTypeDouble:
			data = binary.LittleEndian.AppendUint64(data, math.Float64bits(value.Double()))
		case pcommon.ValueTypeBool:
			if value.Bool() {
				data = append(data, 1)
			} else {
				data = append(data, 0)
			}
		default:
			// Hash the stored JSON so nested duplicate keys and bytes retain their full identity.
			data = appendLogResourceField(data, encoded.Other[key])
		}
	}
	hash := sha256.Sum256(data)
	return uuid.UUID(hash[:16])
}

func appendLogResourceField(data []byte, value string) []byte {
	data = binary.LittleEndian.AppendUint64(data, uint64(len(value)))
	return append(data, value...)
}

// IsCredentialKey identifies transport credentials, including captured HTTP headers.
func IsCredentialKey(key string) bool {
	key = strings.ToLower(key)
	if name, ok := strings.CutPrefix(key, "http.request.header."); ok {
		key = name
	} else if name, ok := strings.CutPrefix(key, "http.response.header."); ok {
		key = name
	}
	switch strings.ReplaceAll(key, "-", "_") {
	case "sts_api_key", "client_sts_api_key", "server_sts_api_key",
		"authorization", "proxy_authorization", "sts_tenant", "x_api_key", "api_key":
		return true
	default:
		return false
	}
}

func containsCredential(value pcommon.Value) bool {
	switch value.Type() {
	case pcommon.ValueTypeMap:
		for key, nested := range value.Map().All() {
			if IsCredentialKey(key) || containsCredential(nested) {
				return true
			}
		}
	case pcommon.ValueTypeSlice:
		for _, nested := range value.Slice().All() {
			if containsCredential(nested) {
				return true
			}
		}
	default:
	}
	return false
}

// AuthScope derives access labels from the original resource. Redacting a name
// before deriving a label could grant access under a different resource's name.
func AuthScope(attrs pcommon.Map) []string {
	cluster, ok := attrs.Get("k8s.cluster.name")
	if !ok || containsCredential(cluster) {
		return []string{}
	}
	name := cluster.AsString()
	result := []string{"k8s.cluster.name:" + name}
	if namespace, exists := attrs.Get("k8s.namespace.name"); exists && !containsCredential(namespace) {
		result = append(result, "k8s.scope:"+name+"/"+namespace.AsString())
	}
	return result
}

func NormalizedResourceRef(attrs pcommon.Map, encoded Attributes) (uuid.UUID, string, error) {
	normalized, service, err := NormalizeResource(attrs)
	if err != nil {
		return uuid.Nil, "", err
	}
	return ResourceRef(normalized, encoded), service, nil
}

func NormalizeResource(attrs pcommon.Map) (pcommon.Map, string, error) {
	service, exists := attrs.Get("service.name")
	if !exists || (service.Type() == pcommon.ValueTypeStr && service.Str() == "") {
		normalized := pcommon.NewMap()
		attrs.CopyTo(normalized)
		attrs = normalized
		attrs.PutStr("service.name", "unknown_service")
		service, _ = attrs.Get("service.name")
	}
	if service.Type() != pcommon.ValueTypeStr {
		return pcommon.Map{}, "", fmt.Errorf("service.name must be a string")
	}
	return attrs, service.Str(), nil
}

func SeverityNumber(n plog.SeverityNumber) (uint8, bool) {
	if n < plog.SeverityNumberUnspecified || n > plog.SeverityNumberFatal4 {
		return uint8(plog.SeverityNumberUnspecified), true
	}
	return uint8(n), false
}

func Body(value pcommon.Value) (string, string, error) {
	if value.Type() == pcommon.ValueTypeStr && value.Str() != "" {
		return value.Str(), "", nil
	}
	if value.Type() == pcommon.ValueTypeEmpty {
		return "", "", nil
	}
	other, err := EncodeAnyValue(value)
	return "", other, err
}
