package sourceparse

import (
	"strings"

	"github.com/Azure/adx-mon/collector/logs/types"
)

// klog (k8s.io/klog/v2) emits multi-line struct-field values in this shape:
//
//	E0624 23:46:07.019880  1 horizontal.go:278] "Unhandled Error" err=<
//		first line of error
//		second line of error
//	 > logger="UnhandledError"
//
// Container runtimes write each physical newline as its own log line (and mark
// it as a "full" CRI line, not a partial), so by the time the lines reach the
// collector the multi-line block has already been split into separate records.
// This parser reassembles them by buffering between the `=<` opener and the
// ` >` closer on a per-stream basis.
//
// Opt-in only: a non-klog stream that happens to contain a line ending in `=<`
// would otherwise be buffered until the size cap forces a flush.
const (
	klogMultilineOpenerSuffix = "=<"
	klogMultilineCloserPrefix = " >"
	klogMultilineMaxBytes     = 1 << 20 // 1 MiB safety cap per block
)

// MultilineKlogParser wraps an inner LogTypeParser and merges klog multi-line
// struct-field blocks (`key=<...>`) that the container runtime has split across
// multiple CRI lines back into a single message.
//
// Not safe for concurrent use.
type MultilineKlogParser struct {
	inner   LogTypeParser
	buffers map[string]*strings.Builder
}

// NewMultilineKlogParser wraps inner with klog multi-line awareness.
func NewMultilineKlogParser(inner LogTypeParser) *MultilineKlogParser {
	return &MultilineKlogParser{
		inner:   inner,
		buffers: make(map[string]*strings.Builder),
	}
}

func (p *MultilineKlogParser) Parse(line string, log *types.Log) (string, bool, error) {
	msg, isPartial, err := p.inner.Parse(line, log)
	if err != nil {
		return "", false, err
	}
	if isPartial {
		// The inner parser is still reassembling a CRI partial; defer to it.
		return "", true, nil
	}

	stream := types.StringOrEmpty(log.GetBodyValue("stream"))
	buf, buffering := p.buffers[stream]

	isOpener := strings.HasSuffix(strings.TrimRight(msg, " \t"), klogMultilineOpenerSuffix)
	isCloser := strings.HasPrefix(msg, klogMultilineCloserPrefix)

	if !buffering {
		if isOpener {
			nb := &strings.Builder{}
			nb.WriteString(msg)
			p.buffers[stream] = nb
			return "", true, nil
		}
		return msg, false, nil
	}

	// Already buffering. A second opener before a closer is a sign of a
	// dropped/truncated block — flush what we have, then start a new buffer
	// from the new opener. We lose the original block's exact timestamp
	// (caller will use the new opener's timestamp), matching CRI partial
	// reassembly semantics that use the flushing line's timestamp.
	if isOpener {
		out := buf.String()
		nb := &strings.Builder{}
		nb.WriteString(msg)
		p.buffers[stream] = nb
		return out, false, nil
	}

	buf.WriteByte('\n')
	buf.WriteString(msg)

	if isCloser {
		out := buf.String()
		delete(p.buffers, stream)
		return out, false, nil
	}

	if buf.Len() >= klogMultilineMaxBytes {
		out := buf.String()
		delete(p.buffers, stream)
		return out, false, nil
	}

	return "", true, nil
}
