package gateway

import (
	"fmt"
	"os"
	"regexp"
	"runtime"
	"sort"
	"strings"
)

var bubbleTag = regexp.MustCompile(`synctest bubble \d+`)

// bubbleStacks is, for a seed that did not converge, where this bubble's goroutines are blocked:
// every goroutine of the calling bubble (other tests' bubbles run in the same process) is written
// to a file, and the summary counts them by their innermost two frames from this module, so the
// report says, say, "6x framePipe.WriteFrame <- mxClient.session" next to "6x conn.ops <-
// OwnerLocator.Owner". That tells a stalled client model from a gateway stuck on a call.
func bubbleStacks(name string) string {
	self := make([]byte, 8<<10)
	tag := bubbleTag.Find(self[:runtime.Stack(self, false)])
	if tag == nil {
		return "(not in a synctest bubble)"
	}
	buf := make([]byte, 64<<20)
	all := string(buf[:runtime.Stack(buf, true)])
	var mine []string
	count := map[string]int{}
	for _, g := range strings.Split(all, "\n\n") {
		header, _, _ := strings.Cut(g, "\n")
		if !strings.Contains(header, string(tag)+"]") && !strings.Contains(header, string(tag)+",") {
			continue
		}
		mine = append(mine, g)
		state := header // "goroutine N [state, …, synctest bubble M]:" -> "[state, …]:"
		if i := strings.IndexByte(header, '['); i >= 0 {
			state = header[i:]
		}
		count[state+" "+innerFrames(g)]++
	}
	keys := make([]string, 0, len(count))
	for k := range count {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return count[keys[i]] > count[keys[j]] })
	var b strings.Builder
	fmt.Fprintf(&b, "%d goroutines in %s", len(mine), tag)
	if f, err := os.CreateTemp("", "aether-dst-stacks-"+strings.ReplaceAll(name, "/", "_")+"-*.txt"); err == nil {
		_, _ = f.WriteString(strings.Join(mine, "\n\n"))
		_ = f.Close()
		fmt.Fprintf(&b, " (all stacks: %s)", f.Name())
	}
	for i, k := range keys {
		if i == 40 {
			fmt.Fprintf(&b, "\n    … %d more kinds", len(keys)-i)
			break
		}
		fmt.Fprintf(&b, "\n    %3dx %s", count[k], k)
	}
	return b.String()
}

// innerFrames is a goroutine's two innermost frames in this module ("a <- b").
func innerFrames(g string) string {
	var fns []string
	for _, l := range strings.Split(g, "\n") {
		if strings.HasPrefix(l, "\t") || strings.HasPrefix(l, "created by ") || !strings.Contains(l, "SamarthParnami/aether/go/") {
			continue
		}
		fn := l[strings.LastIndex(l, "/")+1:]
		if i := strings.Index(fn, "("); i > 0 && strings.HasSuffix(fn, ")") {
			fn = fn[:i]
		}
		fns = append(fns, fn)
		if len(fns) == 2 {
			break
		}
	}
	return strings.Join(fns, " <- ")
}
