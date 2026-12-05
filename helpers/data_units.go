package helpers

import (
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/Trendyol/go-dcp/logger"
)

// maxExactIntFloat64 is the largest power-of-two float64 strictly less than math.MaxInt+1
// (2^63 cannot be represented as int64; float64(math.MaxInt) rounds up to 2^63).
const maxExactIntFloat64 = float64(int(1) << (bits.UintSize - 2))

func panicResolveSizeError(err error) {
	logger.Log.Error("error while resolve size value", "error", err)
	panic(err)
}

func resolveNumericSize(input any) (int, bool, error) {
	switch value := input.(type) {
	case int:
		return checkSignedSize(int64(value))
	case int8:
		return checkSignedSize(int64(value))
	case int16:
		return checkSignedSize(int64(value))
	case int32:
		return checkSignedSize(int64(value))
	case int64:
		return checkSignedSize(value)
	case uint:
		return checkUnsignedSize(uint64(value))
	case uint8:
		return checkUnsignedSize(uint64(value))
	case uint16:
		return checkUnsignedSize(uint64(value))
	case uint32:
		return checkUnsignedSize(uint64(value))
	case uint64:
		return checkUnsignedSize(value)
	case float32:
		return checkFloatSize(float64(value))
	case float64:
		return checkFloatSize(value)
	}
	return 0, false, nil
}

func checkSignedSize(value int64) (int, bool, error) {
	if value < 0 {
		return 0, true, fmt.Errorf("negative size value is not allowed: %d", value)
	}
	if value > math.MaxInt {
		return 0, true, fmt.Errorf("size value out of range: %d", value)
	}
	return int(value), true, nil
}

func checkUnsignedSize(value uint64) (int, bool, error) {
	if value > math.MaxInt {
		return 0, true, fmt.Errorf("size value overflows int: %d", value)
	}
	return int(value), true, nil
}

func checkFloatSize(value float64) (int, bool, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value >= maxExactIntFloat64 {
		return 0, true, fmt.Errorf("invalid float size value: %v", value)
	}
	return int(value), true, nil
}

func ParseUnionIntOrStringValue(input any) (int, error) {
	if result, ok, err := resolveNumericSize(input); ok {
		return result, err
	}

	if value, ok := input.(string); ok {
		value = strings.TrimSpace(value)
		intValue, err := strconv.ParseInt(value, 10, 64)
		if err == nil {
			if intValue < 0 || intValue > math.MaxInt {
				return 0, fmt.Errorf("size value out of range: %d", intValue)
			}
			return int(intValue), nil
		}

		return convertSizeUnitToByte(value)
	}

	return 0, nil
}

func ResolveUnionIntOrStringValue(input any) int {
	result, err := ParseUnionIntOrStringValue(input)
	if err != nil {
		panicResolveSizeError(err)
	}
	return result
}

func convertSizeUnitToByte(str string) (int, error) {
	if len(str) < 2 {
		return 0, fmt.Errorf("invalid input: %s", str)
	}

	// Determine the unit (B, KB, MB, GB)
	unit := str[len(str)-2:]
	sizeStr := str[:len(str)-2]

	upperUnit := strings.ToUpper(unit)
	if upperUnit != "KB" && upperUnit != "MB" && upperUnit != "GB" && strings.HasSuffix(upperUnit, "B") {
		prev := unit[0]
		if (prev >= '0' && prev <= '9') || prev == ' ' {
			unit = "B"
			sizeStr = str[:len(str)-1]
		}
	}

	// Extract the numeric part of the input
	sizeStr = strings.TrimSpace(sizeStr)
	sizeStr = strings.ReplaceAll(sizeStr, ",", ".")

	size, err := strconv.ParseFloat(sizeStr, 64)
	if err != nil {
		return 0, fmt.Errorf("cannot extract numeric part for the input %s, err = %w", str, err)
	}
	if math.IsNaN(size) || math.IsInf(size, 0) || size < 0 {
		return 0, fmt.Errorf("invalid numeric value for the input %s", str)
	}

	var multiplier float64
	switch strings.ToUpper(unit) {
	case "B":
		multiplier = 1
	case "KB":
		multiplier = 1024
	case "MB":
		multiplier = 1024 * 1024
	case "GB":
		multiplier = 1024 * 1024 * 1024
	default:
		return 0, fmt.Errorf("unsupported unit: %s, you can specify one of B, KB, MB and GB", unit)
	}

	bytesVal := size * multiplier
	if math.IsInf(bytesVal, 0) || bytesVal >= maxExactIntFloat64 {
		return 0, fmt.Errorf("size value overflows int: %s", str)
	}

	return int(bytesVal), nil
}
