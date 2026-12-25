package gateway

import (
	"log"
	"sync"
	"time"
)

// refusalLogEvery bounds how often one kind of handshake refusal is logged.
const refusalLogEvery = time.Minute

// sampledLog writes its line at most once per refusalLogEvery and counts what it held back, so a
// replayed bad token can't flood the log. At about 100 bytes a line, 1,000 refusals a second would
// be about 8.6 GB a day of log ingestion (roughly $4–6/day at CloudWatch Logs prices); sampled, it
// is one line a minute. The zero value is ready to use.
type sampledLog struct {
	mu         sync.Mutex
	last       time.Time
	suppressed int
}

// event logs line unless one was logged less than refusalLogEvery before now. The next line that is
// logged reports how many were held back.
func (l *sampledLog) event(now time.Time, line string) {
	l.mu.Lock()
	if !l.last.IsZero() && now.Sub(l.last) < refusalLogEvery {
		l.suppressed++
		l.mu.Unlock()
		return
	}
	held := l.suppressed
	l.last, l.suppressed = now, 0
	l.mu.Unlock()
	if held > 0 {
		log.Printf("%s (%d more since the last line)", line, held)
		return
	}
	log.Print(line)
}
