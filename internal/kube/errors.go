package kube

import (
	"errors"
	"fmt"
	"net/http"
)

// Status reasons, as in metav1.StatusReason.
const (
	ReasonNotFound      = "NotFound"
	ReasonAlreadyExists = "AlreadyExists"
	ReasonConflict      = "Conflict"
)

// StatusError is an API server response outside the 2xx range.
type StatusError struct {
	Code    int
	Reason  string
	Message string
}

func (e *StatusError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("Kubernetes API answered %d %s", e.Code, http.StatusText(e.Code))
}

// IsNotFound reports whether err means the object does not exist, like
// apierrors.IsNotFound.
func IsNotFound(err error) bool { return reason(err) == ReasonNotFound }

// IsAlreadyExists reports whether a create failed because the object exists,
// like apierrors.IsAlreadyExists.
func IsAlreadyExists(err error) bool { return reason(err) == ReasonAlreadyExists }

func reason(err error) string {
	var status *StatusError
	if !errors.As(err, &status) {
		return ""
	}
	return status.Reason
}

// status is the metav1.Status the API server returns with an error.
type status struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
	Reason  string `json:"reason"`
	Code    int    `json:"code"`
}

// reasonForCode is what client-go assumes when a response carries no Status
// reason, for example from a proxy in front of the API server.
func reasonForCode(method string, code int) string {
	switch code {
	case http.StatusNotFound:
		return ReasonNotFound
	case http.StatusConflict:
		if method == http.MethodPost {
			return ReasonAlreadyExists
		}
		return ReasonConflict
	case http.StatusUnauthorized:
		return "Unauthorized"
	case http.StatusForbidden:
		return "Forbidden"
	case http.StatusTooManyRequests:
		return "TooManyRequests"
	case http.StatusServiceUnavailable:
		return "ServiceUnavailable"
	case http.StatusGatewayTimeout:
		return "Timeout"
	}
	if code >= 500 {
		return "InternalError"
	}
	return ""
}
