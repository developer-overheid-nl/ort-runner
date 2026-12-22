package kube

import (
	"errors"
	"strconv"
	"strings"
)

// Quantity is a Kubernetes resource quantity such as "200m" or "4Gi". It is
// sent as written; the API server stores it in canonical form ("2000m"
// becomes "2").
type Quantity string

var errQuantityFormat = errors.New("quantities must match the regular expression '^([+-]?[0-9.]+)([eEinumkKMGTP]*[-+]?[0-9]*)$'")

// ParseQuantity accepts exactly the strings resource.ParseQuantity of
// k8s.io/apimachinery accepts.
func ParseQuantity(value string) (Quantity, error) {
	if _, _, _, err := parseQuantity(value); err != nil {
		return "", err
	}
	return Quantity(value), nil
}

// Sign returns -1, 0 or 1 for a negative, zero or positive quantity, and 0 for
// a quantity that does not parse. The API server rounds a positive amount
// below one nano up to 1n, so any non-zero digit counts.
func (q Quantity) Sign() int {
	positive, num, denom, err := parseQuantity(string(q))
	if err != nil || strings.Trim(num+denom, "0") == "" {
		return 0
	}
	if positive {
		return 1
	}
	return -1
}

func (q Quantity) String() string { return string(q) }

// parseQuantity follows parseQuantityString and the suffix rules of
// k8s.io/apimachinery/pkg/api/resource.
func parseQuantity(str string) (positive bool, num, denom string, err error) {
	if str == "" {
		return false, "", "", errQuantityFormat
	}
	positive = true
	pos, end := 0, len(str)
	switch str[0] {
	case '-':
		positive = false
		pos++
	case '+':
		pos++
	}
	digits := func(from int) int {
		for from < end && str[from] >= '0' && str[from] <= '9' {
			from++
		}
		return from
	}
	numEnd := digits(pos)
	num = str[pos:numEnd]
	pos = numEnd
	if pos < end && str[pos] == '.' {
		denomEnd := digits(pos + 1)
		denom = str[pos+1 : denomEnd]
		pos = denomEnd
	}
	// Without digits, such as "+" or "Gi", the amount is zero.
	suffix := str[pos:]
	if !validSuffix(suffix) {
		return false, "", "", errQuantityFormat
	}
	return positive, num, denom, nil
}

func validSuffix(suffix string) bool {
	switch suffix {
	case "", "n", "u", "m", "k", "M", "G", "T", "P", "E", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei":
		return true
	}
	if len(suffix) > 1 && (suffix[0] == 'e' || suffix[0] == 'E') {
		exponent := suffix[1:]
		// The grammar allows one sign and digits only.
		if strings.Trim(exponent[1:], "0123456789") != "" || strings.Trim(exponent[:1], "+-0123456789") != "" {
			return false
		}
		// apimachinery truncates the exponent to int32; refuse that instead.
		_, err := strconv.ParseInt(exponent, 10, 32)
		return err == nil
	}
	return false
}
