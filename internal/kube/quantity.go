package kube

import (
	"errors"
	"math/big"
	"strconv"
	"strings"
)

// Quantity is a Kubernetes resource quantity such as "200m" or "4Gi" in the
// canonical form the API server stores ("2000m" becomes "2"). ParseQuantity
// produces that form, so the Job spec and its hash are byte for byte what
// client-go sent.
type Quantity string

var (
	errQuantityFormat  = errors.New("quantities must match the regular expression '^([+-]?[0-9.]+)([eEinumkKMGTP]*[-+]?[0-9]*)$'")
	errQuantitySuffix  = errors.New("unable to parse quantity's suffix")
	errQuantityNumeric = errors.New("unable to parse numeric part of quantity")
)

// ParseQuantity accepts exactly the strings resource.ParseQuantity of
// k8s.io/apimachinery accepts and returns the string resource.Quantity's
// String method gives for it.
func ParseQuantity(value string) (Quantity, error) {
	canonical, err := canonicalQuantity(value)
	if err != nil {
		return "", err
	}
	return Quantity(canonical), nil
}

// Sign returns -1, 0 or 1 for a negative, zero or positive quantity, and 0 for
// a quantity that does not parse. The API server rounds a positive amount
// below one nano up to 1n, so any non-zero digit counts.
func (q Quantity) Sign() int {
	positive, _, num, denom, suffix, err := parseQuantityString(string(q))
	if err != nil || !validSuffix(suffix) || strings.Trim(num+denom, "0") == "" {
		return 0
	}
	if positive {
		return 1
	}
	return -1
}

func (q Quantity) String() string { return string(q) }

type quantityFormat int

const (
	decimalSI quantityFormat = iota
	binarySI
	decimalExponent
)

const nanoScale = -9

var (
	bigTen      = big.NewInt(10)
	big1024     = big.NewInt(1024)
	maxAllowed  = big.NewInt(1<<63 - 1)
	decSuffixes = map[int]string{-9: "n", -6: "u", -3: "m", 0: "", 3: "k", 6: "M", 9: "G", 12: "T", 15: "P", 18: "E"}
	binSuffixes = map[int]string{0: "", 10: "Ki", 20: "Mi", 30: "Gi", 40: "Ti", 50: "Pi", 60: "Ei"}
)

// canonicalQuantity follows resource.ParseQuantity and Quantity.String of
// k8s.io/apimachinery v0.37.4, including the cases where String returns the
// input unchanged because ParseQuantity found it already canonical.
func canonicalQuantity(str string) (string, error) {
	if str == "" {
		return "", errQuantityFormat
	}
	if str == "0" {
		return str, nil
	}
	positive, value, num, denom, suffix, err := parseQuantityString(str)
	if err != nil {
		return "", err
	}
	base, exponent, format, ok := interpretSuffix(suffix)
	if !ok {
		return "", errQuantitySuffix
	}

	// The fast path of ParseQuantity: an amount that fits an int64.
	precision, scale, mantissa := 0, 0, int64(1)
	switch format {
	case decimalExponent, decimalSI:
		scale = exponent
		precision = 18 - (len(num) + len(denom))
	case binarySI:
		if exponent >= 0 && len(denom) == 0 {
			mantissa <<= uint(exponent)
			precision = 15 - len(num) - int(float32(exponent)*3/10) - 1
		} else {
			precision = -1
		}
	}
	if precision >= 0 {
		scale -= len(denom)
		if scale >= nanoScale {
			shifted := num + denom
			parsed, err := strconv.ParseInt(shifted, 10, 64)
			if err != nil {
				return "", errQuantityNumeric
			}
			amount := new(big.Int).Mul(big.NewInt(parsed), big.NewInt(mantissa))
			if amount.IsInt64() {
				if !positive {
					amount.Neg(amount)
				}
				switch format {
				case binarySI:
					if exponent%10 == 0 && parsed&0x07 != 0 {
						return str, nil
					}
				default:
					if scale%3 == 0 && !strings.HasSuffix(shifted, "000") && shifted[0] != '0' {
						return str, nil
					}
				}
				return canonicalString(amount, scale, format), nil
			}
		}
	}

	// The slow path: an exact decimal amount.
	amount, decimalScale, ok := parseDecimal(value)
	if !ok {
		return "", errQuantityNumeric
	}
	if base == 10 {
		decimalScale += exponent
	} else {
		amount.Lsh(amount, uint(exponent))
	}
	negative := amount.Sign() < 0
	amount.Abs(amount)
	if amount.Sign() != 0 && decimalScale < nanoScale {
		// Round up to whole nanos.
		divisor := pow10(nanoScale - decimalScale)
		quotient, remainder := new(big.Int).QuoRem(amount, divisor, new(big.Int))
		if remainder.Sign() != 0 {
			quotient.Add(quotient, big.NewInt(1))
		}
		amount, decimalScale = quotient, nanoScale
	}
	if format == binarySI && compareScaled(amount, decimalScale, maxAllowed) > 0 {
		amount, decimalScale = new(big.Int).Set(maxAllowed), 0
	}
	if format == binarySI && amount.Sign() > 0 && compareScaled(amount, decimalScale, big.NewInt(1)) < 0 {
		format = decimalSI
	}
	if negative {
		amount.Neg(amount)
	}
	return canonicalString(amount, decimalScale, format), nil
}

// canonicalString is Quantity.CanonicalizeBytes for amount × 10^scale.
func canonicalString(amount *big.Int, scale int, format quantityFormat) string {
	if amount.Sign() == 0 {
		return "0"
	}
	if format == binarySI {
		format = decimalSI
		if compareScaled(new(big.Int).Abs(amount), scale, big1024) >= 0 {
			if integer, exact := scaledInteger(amount, scale); exact {
				value, times := removeFactors(integer, big1024)
				return value.String() + binSuffixes[times*10]
			}
		}
	}

	value, times := removeFactors(new(big.Int).Set(amount), bigTen)
	exponent := scale + times
	for exponent%3 != 0 {
		value.Mul(value, bigTen)
		exponent--
	}
	if format == decimalExponent {
		if exponent == 0 {
			return value.String()
		}
		return value.String() + "e" + strconv.Itoa(exponent)
	}
	// Beyond E there is no suffix; apimachinery then drops the exponent too.
	return value.String() + decSuffixes[exponent]
}

func pow10(n int) *big.Int { return new(big.Int).Exp(bigTen, big.NewInt(int64(n)), nil) }

// compareScaled compares amount × 10^scale with other.
func compareScaled(amount *big.Int, scale int, other *big.Int) int {
	left, right := new(big.Int).Set(amount), new(big.Int).Set(other)
	if scale > 0 {
		left.Mul(left, pow10(scale))
	} else if scale < 0 {
		right.Mul(right, pow10(-scale))
	}
	return left.Cmp(right)
}

// scaledInteger returns amount × 10^scale and whether that is a whole number.
func scaledInteger(amount *big.Int, scale int) (*big.Int, bool) {
	if scale >= 0 {
		return new(big.Int).Mul(amount, pow10(scale)), true
	}
	quotient, remainder := new(big.Int).QuoRem(amount, pow10(-scale), new(big.Int))
	return quotient, remainder.Sign() == 0
}

func removeFactors(value, factor *big.Int) (*big.Int, int) {
	times := 0
	quotient, remainder := new(big.Int), new(big.Int)
	for value.Sign() != 0 {
		quotient.QuoRem(value, factor, remainder)
		if remainder.Sign() != 0 {
			break
		}
		value, quotient = quotient, value
		times++
	}
	return value, times
}

// parseDecimal parses a signed decimal such as "-1.5" or "1." into
// unscaled × 10^scale, like inf.Dec.SetString.
func parseDecimal(value string) (*big.Int, int, bool) {
	integer, fraction, _ := strings.Cut(value, ".")
	amount, ok := new(big.Int).SetString(integer+fraction, 10)
	if !ok {
		return nil, 0, false
	}
	return amount, -len(fraction), true
}

func interpretSuffix(suffix string) (base, exponent int, format quantityFormat, ok bool) {
	for e, s := range decSuffixes {
		if s == suffix {
			return 10, e, decimalSI, true
		}
	}
	for e, s := range binSuffixes {
		if s == suffix && e != 0 {
			return 2, e, binarySI, true
		}
	}
	if len(suffix) > 1 && (suffix[0] == 'E' || suffix[0] == 'e') {
		parsed, err := strconv.ParseInt(suffix[1:], 10, 64)
		if err != nil {
			return 0, 0, decimalExponent, false
		}
		return 10, int(int32(parsed)), decimalExponent, true
	}
	return 0, 0, decimalSI, false
}

func validSuffix(suffix string) bool {
	_, _, _, ok := interpretSuffix(suffix)
	return ok
}

// parseQuantityString is parseQuantityString of
// k8s.io/apimachinery/pkg/api/resource.
func parseQuantityString(str string) (positive bool, value, num, denom, suffix string, err error) {
	positive = true
	pos, end := 0, len(str)
	if pos < end {
		switch str[0] {
		case '-':
			positive = false
			pos++
		case '+':
			pos++
		}
	}
	// Strip leading zeros.
	for ; ; pos++ {
		if pos >= end {
			return positive, "0", "0", "", "", nil
		}
		if str[pos] != '0' {
			break
		}
	}
	// The numerator.
	i := pos
	for i < end && isDigit(str[i]) {
		i++
	}
	num = str[pos:i]
	if i >= end {
		return positive, str, num, "", "", nil
	}
	pos = i
	if num == "" {
		num = "0"
	}
	// The denominator.
	if str[pos] == '.' {
		pos++
		i = pos
		for i < end && isDigit(str[i]) {
			i++
		}
		denom = str[pos:i]
		if i >= end {
			return positive, str, num, denom, "", nil
		}
		pos = i
	}
	value = str[:pos]
	// The suffix.
	suffixStart := pos
	for i = pos; i < end && strings.IndexByte("eEinumkKMGTP", str[i]) >= 0; i++ {
	}
	if i >= end {
		return positive, value, num, denom, str[suffixStart:], nil
	}
	pos = i
	if str[pos] == '-' || str[pos] == '+' {
		pos++
	}
	for i = pos; i < end; i++ {
		if !isDigit(str[i]) {
			return positive, "", "", "", "", errQuantityFormat
		}
	}
	return positive, value, num, denom, str[suffixStart:], nil
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
