package transfer

import (
	"context"
	"fmt"

	cafiv1 "github.com/VincentChalnot/cafi/internal/proto/cafi/v1"
)

// Capability is what a client announces in its handshake when it serves
// chunked transfers (PullRequest.chunked). A client without it is served by
// the whole-file path.
const Capability = "chunked-transfer"

// FromClient maps the error a holder reports to the error of the transfer.
func FromClient(e *cafiv1.BlobError) error {
	switch e.GetCode() {
	case cafiv1.PullErrorCode_PULL_ERROR_NOT_FOUND, cafiv1.PullErrorCode_PULL_ERROR_CHANGED:
		return ErrChanged
	case cafiv1.PullErrorCode_PULL_ERROR_BUSY:
		return ErrBusy
	case cafiv1.PullErrorCode_PULL_ERROR_TOO_LARGE, cafiv1.PullErrorCode_PULL_ERROR_PERMISSION_DENIED:
		return ErrRefused
	case cafiv1.PullErrorCode_PULL_ERROR_CANCELLED:
		return context.Canceled
	}
	return fmt.Errorf("the holder could not read the file (%s): %s", e.GetCode(), e.GetMessage())
}
