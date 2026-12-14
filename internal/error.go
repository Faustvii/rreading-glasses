package internal

import (
	"errors"
	"fmt"
	"net/http"
)

var (
	errNotFound   = statusErr(http.StatusNotFound)
	errBadRequest = statusErr(http.StatusBadRequest)

	errMissingIDs = errors.Join(fmt.Errorf(`missing "ids"`), errBadRequest)

	// errCatalogTruncated reports that the upstream refuses to page further
	// through an author's catalogue. Items yielded before it are valid, but
	// the catalogue is incomplete and retrying cannot get past the limit.
	errCatalogTruncated = errors.New("upstream catalogue truncated")
)

// Truncation reasons recorded for an author whose refresh stopped early.
const (
	truncatedPageLimit    = "upstream page limit"
	truncatedRatingFloor  = "rating floor"
	truncatedLegacyPages  = "legacy page limit"
	truncatedLocalEdition = "local edition limit"
)

// truncationErr is an errCatalogTruncated that carries the reason the
// catalogue stopped, so the controller can record it.
type truncationErr struct {
	reason string
	err    error
}

func (e truncationErr) Error() string {
	if e.err == nil {
		return fmt.Sprintf("%s: %s", errCatalogTruncated, e.reason)
	}
	return fmt.Sprintf("%s: %s: %s", errCatalogTruncated, e.reason, e.err)
}

func (e truncationErr) Is(target error) bool { return target == errCatalogTruncated }

func (e truncationErr) Unwrap() error { return e.err }

// truncationReason returns the reason carried by a truncation error, and the
// upstream page limit for a plain errCatalogTruncated.
func truncationReason(err error) string {
	var te truncationErr
	if errors.As(err, &te) && te.reason != "" {
		return te.reason
	}
	return truncatedPageLimit
}

type statusErr int

var _ error = (*statusErr)(nil)

func (s statusErr) Status() int {
	return int(s)
}

func (s statusErr) Error() string {
	return fmt.Sprintf("HTTP %d: %s", s, http.StatusText(int(s)))
}
