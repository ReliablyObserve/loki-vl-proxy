package proxy

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// boundIs reports whether err is the resolver's answer to a request over id's bound: Loki's limit text, with the
// bound behind it.
func boundIs(err error, id limitspec.ID) bool {
	e, ok := lokierr.As(err)
	if !ok || e.Msg() != lokierr.MsgLimitReached {
		return false
	}
	got, ok := boundOf(err)
	return ok && got == id
}
