package sourceparse

import (
	"strings"
	"testing"

	"github.com/Azure/adx-mon/collector/logs/types"
	"github.com/stretchr/testify/require"
)

// criLine builds a CRI-formatted line with the given stream and payload.
func criLine(stream, payload string) string {
	return "2021-07-01T00:00:00.000000000Z " + stream + " F " + payload
}

func TestMultilineKlogParser_PassesThroughSingleLine(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())
	log := types.NewLog()

	msg, isPartial, err := p.Parse(criLine("stderr", `E0624 23:45:11.925005       1 horizontal.go:279] "Unhandled Error" err="single line error" logger="UnhandledError"`), log)
	require.NoError(t, err)
	require.False(t, isPartial)
	require.Contains(t, msg, "single line error")
	require.Equal(t, "stderr", types.StringOrEmpty(log.GetBodyValue("stream")))
}

func TestMultilineKlogParser_AssemblesKlogMultilineBlock(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	lines := []string{
		`E0624 23:46:07.019880       1 horizontal.go:278] "Unhandled Error" err=<`,
		"\tfailed to compute desired number of replicas",
		"\tmissing required parameter \"end\" in [triggerMetadata]",
		"\terror parsing start schedule: empty spec string",
		` > logger="UnhandledError"`,
	}

	var got string
	for i, payload := range lines {
		log := types.NewLog()
		msg, isPartial, err := p.Parse(criLine("stderr", payload), log)
		require.NoError(t, err)
		if i < len(lines)-1 {
			require.True(t, isPartial, "line %d should be partial", i)
		} else {
			require.False(t, isPartial, "final line should flush")
			got = msg
		}
	}

	require.Contains(t, got, "horizontal.go:278")
	require.Contains(t, got, "failed to compute desired number of replicas")
	require.Contains(t, got, "missing required parameter")
	require.Contains(t, got, "error parsing start schedule")
	require.Contains(t, got, `> logger="UnhandledError"`)
	// Ensure lines are joined with newlines, not concatenated.
	require.Equal(t, 4, strings.Count(got, "\n"))
}

func TestMultilineKlogParser_HandlesTwoBlocksInSequence(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	block1 := []string{
		`E0624 12:00:00.000000       1 a.go:1] "X" err=<`,
		"\tline a1",
		` > logger="X"`,
	}
	block2 := []string{
		`E0624 12:00:01.000000       1 b.go:2] "Y" err=<`,
		"\tline b1",
		"\tline b2",
		` > logger="Y"`,
	}

	feed := func(t *testing.T, lines []string) string {
		var out string
		for i, payload := range lines {
			log := types.NewLog()
			msg, isPartial, err := p.Parse(criLine("stderr", payload), log)
			require.NoError(t, err)
			if i < len(lines)-1 {
				require.True(t, isPartial)
			} else {
				require.False(t, isPartial)
				out = msg
			}
		}
		return out
	}

	out1 := feed(t, block1)
	out2 := feed(t, block2)

	require.Contains(t, out1, "line a1")
	require.NotContains(t, out1, "line b1")
	require.Contains(t, out2, "line b1")
	require.Contains(t, out2, "line b2")
}

func TestMultilineKlogParser_StreamsAreIsolated(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	steps := []struct {
		stream     string
		payload    string
		wantPart   bool
		wantInMsg  string
		wantNotMsg string
	}{
		{stream: "stderr", payload: `E0624 12:00:00.000000       1 a.go:1] "X" err=<`, wantPart: true},
		{stream: "stdout", payload: `I0624 12:00:00.000000       1 c.go:1] regular stdout line`, wantPart: false, wantInMsg: "regular stdout line"},
		{stream: "stderr", payload: "\tstderr continuation", wantPart: true},
		{stream: "stderr", payload: ` > logger="X"`, wantPart: false, wantInMsg: "stderr continuation", wantNotMsg: "regular stdout line"},
	}

	for i, step := range steps {
		log := types.NewLog()
		msg, isPartial, err := p.Parse(criLine(step.stream, step.payload), log)
		require.NoError(t, err)
		require.Equal(t, step.wantPart, isPartial, "step %d", i)
		if !isPartial && step.wantInMsg != "" {
			require.Contains(t, msg, step.wantInMsg, "step %d", i)
		}
		if !isPartial && step.wantNotMsg != "" {
			require.NotContains(t, msg, step.wantNotMsg, "step %d", i)
		}
	}
}

func TestMultilineKlogParser_OpenerWhileBufferingFlushesPrevious(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	// Open a block but never close it; a second opener arrives.
	steps := []string{
		`E0624 12:00:00.000000       1 a.go:1] "X" err=<`,
		"\tdropped block continuation",
		`E0624 12:00:01.000000       1 b.go:2] "Y" err=<`, // new opener — should flush prev
	}

	var flushed string
	for i, payload := range steps {
		log := types.NewLog()
		msg, isPartial, err := p.Parse(criLine("stderr", payload), log)
		require.NoError(t, err)
		if i < 2 {
			require.True(t, isPartial)
		} else {
			require.False(t, isPartial, "second opener should flush previous block")
			flushed = msg
		}
	}
	require.Contains(t, flushed, "dropped block continuation")
	require.NotContains(t, flushed, "b.go:2")

	// Buffer should now contain the new opener; closing it returns only it.
	log := types.NewLog()
	msg, isPartial, err := p.Parse(criLine("stderr", ` > logger="Y"`), log)
	require.NoError(t, err)
	require.False(t, isPartial)
	require.Contains(t, msg, "b.go:2")
	require.NotContains(t, msg, "dropped block continuation")
}

func TestMultilineKlogParser_SizeCapForceFlushes(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	log := types.NewLog()
	_, isPartial, err := p.Parse(criLine("stderr", `E0624 12:00:00.000000       1 a.go:1] "X" err=<`), log)
	require.NoError(t, err)
	require.True(t, isPartial)

	// Feed a continuation line large enough to push the buffer past the cap.
	big := strings.Repeat("x", klogMultilineMaxBytes+1)
	log = types.NewLog()
	msg, isPartial, err := p.Parse(criLine("stderr", "\t"+big), log)
	require.NoError(t, err)
	require.False(t, isPartial, "buffer should force-flush at size cap")
	require.Contains(t, msg, "a.go:1")
	require.Contains(t, msg, big[:100])
}

func TestMultilineKlogParser_DefersToInnerPartial(t *testing.T) {
	p := NewMultilineKlogParser(NewCriParser())

	// CRI 'P' (partial) tag — inner parser should buffer and our wrapper
	// should report partial without entering its own buffering state.
	log := types.NewLog()
	_, isPartial, err := p.Parse("2021-07-01T00:00:00.000000000Z stderr P klog partial start", log)
	require.NoError(t, err)
	require.True(t, isPartial)

	log = types.NewLog()
	msg, isPartial, err := p.Parse("2021-07-01T00:00:00.000000000Z stderr F end", log)
	require.NoError(t, err)
	require.False(t, isPartial)
	require.Equal(t, "klog partial startend", msg)
}
