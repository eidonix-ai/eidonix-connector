package main

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/eidonix-ai/eidonix-connector/internal/config"
	"github.com/eidonix-ai/eidonix-connector/internal/connector"
	"github.com/eidonix-ai/eidonix-connector/internal/session"
	"github.com/eidonix-ai/eidonix-connector/internal/status"
)

// Defaults for run; tests shorten them.
const (
	defaultDrainTimeout = 10 * time.Minute
	// reloadEstablishTimeout is how long a reload waits for the new session
	// to come up before giving up and keeping the old one.
	reloadEstablishTimeout = time.Minute
)

type runOptions struct {
	// signals delivers SIGINT, SIGTERM, SIGHUP and SIGUSR1 (as unix.Signal).
	signals <-chan os.Signal
	// drainTimeout bounds a stop (SIGINT/SIGTERM).
	drainTimeout time.Duration
	// establishTimeout bounds how long a reload waits for its new session.
	establishTimeout time.Duration
	// statusInterval is how often the status file is rewritten when nothing changed.
	statusInterval time.Duration
}

// liveSession is one upstream session with the configuration and handler it
// serves. Its lifecycle: running, then (optionally) draining, then exited.
type liveSession struct {
	upstream string // empty in single-upstream mode
	cfg      *config.Config
	handler  *connector.Connector
	cancel   context.CancelFunc
	drain    chan struct{}
	upOnce   sync.Once

	mu    sync.Mutex
	state session.State

	// Supervisor-only.
	draining       bool
	timer          *time.Timer // ends a drain that outlasts its bound
	establishTimer *time.Timer // bounds how long a reload session has to connect
	err            error       // result of the session, valid once it has exited
}

func (l *liveSession) snapshot() session.State {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state
}

func (l *liveSession) stopEstablishTimer() {
	if l.establishTimer != nil {
		l.establishTimer.Stop()
		l.establishTimer = nil
	}
}

// startDrain asks the session to drain; after bound the supervisor ends
// whatever is still running.
func (l *liveSession) startDrain(bound time.Duration, logger *log.Logger) {
	if l.draining {
		return
	}
	l.draining = true
	close(l.drain)
	l.timer = time.AfterFunc(bound, func() {
		prefix := ""
		if l.upstream != "" {
			prefix = "upstream " + l.upstream + " "
		}
		logger.Printf("drain of %ssession %s reached its %s bound; ending the streams still running", prefix, l.snapshot().SessionID, bound)
		l.cancel()
	})
}

// upstreamSlot tracks the active session (and an optional incoming reload
// session) for one configured upstream.
type upstreamSlot struct {
	name   string
	active *liveSession
	next   *liveSession
}

// run serves until SIGINT/SIGTERM. SIGHUP reloads the file; SIGUSR1 reopens
// the access log.
//
// A reload loads and validates the file (a rejected file keeps the running
// configuration), starts a new session for each changed upstream and, once
// established, drains the old one: it tells the hub (draining), refuses
// streams that still arrive, lets running streams finish and closes, at most
// the longest idle-timeout of the old configuration (15 minutes at most)
// later. In multi-upstream mode, upstreams whose configuration did not change
// keep running untouched (unless nothing changed at all, in which case SIGHUP
// rolls all sessions over). If a new session does not come up in time the old
// one keeps serving.
//
// A stop drains the same way, bounded by drainTimeout; a second stop signal
// ends everything at once.
func run(path string, cfg *config.Config, errOut io.Writer, o runOptions) error {
	logger := log.New(errOut, "", log.LstdFlags)
	if o.drainTimeout <= 0 {
		o.drainTimeout = defaultDrainTimeout
	}
	if o.establishTimeout <= 0 {
		o.establishTimeout = reloadEstablishTimeout
	}
	if o.statusInterval <= 0 {
		o.statusInterval = status.Interval
	}

	initialSlices := cfg.Split()
	initialHandlers, err := prepareHandlers(initialSlices)
	if err != nil {
		return err
	}

	changed := make(chan struct{}, 1)
	exited := make(chan *liveSession, 64)
	upCh := make(chan *liveSession, 64)
	timeoutCh := make(chan *liveSession, 64)
	running := 0

	start := func(upstream string, sc *config.Config, h *connector.Connector) *liveSession {
		ctx, cancel := context.WithCancel(context.Background())
		l := &liveSession{
			upstream: upstream,
			cfg:      sc,
			handler:  h,
			cancel:   cancel,
			drain:    make(chan struct{}),
		}
		onState := func(st session.State) {
			l.mu.Lock()
			l.state = st
			l.mu.Unlock()
			if st.Connected {
				l.upOnce.Do(func() { upCh <- l })
			}
			select {
			case changed <- struct{}{}:
			default:
			}
		}
		running++
		go func() { l.err = session.RunWith(ctx, sc, h, version, l.drain, onState); exited <- l }()
		return l
	}

	var (
		slots             = map[string]*upstreamSlot{}
		order             = make([]string, 0, len(initialSlices))
		topSite           = cfg.Site
		multi             = cfg.MultiUpstream()
		olds              []*liveSession // draining, abandoned or ended sessions awaiting exit
		stopping          bool
		stopTimeout       <-chan time.Time
		statusPath        = cfg.StatusFile
		pendingStatusPath string
		lastWriteOK       = true
	)
	for i, sc := range initialSlices {
		name := sc.Upstream.Name
		order = append(order, name)
		slots[name] = &upstreamSlot{
			name:   name,
			active: start(name, sc, initialHandlers[i]),
		}
	}

	tick := time.NewTicker(o.statusInterval)
	defer tick.Stop()
	defer func() { status.Remove(statusPath) }()

	handlers := func() []*connector.Connector {
		var hs []*connector.Connector
		for _, name := range order {
			if slot := slots[name]; slot != nil {
				if slot.active != nil {
					hs = append(hs, slot.active.handler)
				}
				if slot.next != nil {
					hs = append(hs, slot.next.handler)
				}
			}
		}
		for _, l := range olds {
			if l != nil {
				hs = append(hs, l.handler)
			}
		}
		return hs
	}

	hasLiveSessions := func() bool {
		for _, slot := range slots {
			if slot.active != nil || slot.next != nil {
				return true
			}
		}
		return false
	}

	writeStatus := func() {
		f := status.File{
			Version:   version,
			Site:      topSite,
			PID:       os.Getpid(),
			UpdatedAt: time.Now().UTC(),
			Draining:  []status.Draining{},
			Services:  []status.Service{},
		}
		for _, l := range olds {
			if l.draining && l.snapshot().Connected {
				st := l.snapshot()
				f.Draining = append(f.Draining, status.Draining{
					Upstream:  l.upstream,
					SessionID: st.SessionID,
					Since:     st.DrainingAt.UTC(),
					InFlight:  l.handler.InFlight(),
				})
			}
		}
		if multi {
			allConnected := len(order) > 0
			for _, name := range order {
				slot := slots[name]
				if slot == nil || slot.active == nil {
					allConnected = false
					continue
				}
				st := slot.active.snapshot()
				u := status.Upstream{
					Name:      name,
					Site:      slot.active.cfg.Site,
					Connected: st.Connected,
					HubURL:    slot.active.cfg.Upstream.URL,
					Hub:       st.Hub,
					SessionID: st.SessionID,
				}
				if st.Connected {
					since := st.Since.UTC()
					u.ConnectedSince = &since
				} else {
					allConnected = false
				}
				if st.LastError != "" {
					at := st.LastErrorAt.UTC()
					u.LastError, u.LastErrorAt = st.LastError, &at
				}
				f.Upstreams = append(f.Upstreams, u)
				for _, s := range slot.active.handler.Snapshot() {
					f.Services = append(f.Services, status.Service{
						Name:          s.Name,
						Upstream:      name,
						Kind:          s.Kind,
						Healthy:       s.Healthy,
						Health:        s.Health,
						InFlight:      s.InFlight,
						MaxConcurrent: s.MaxConcurrent,
						Requests1h:    s.Requests,
						Errors1h:      s.Errors,
					})
				}
			}
			f.Connected = allConnected && len(f.Upstreams) > 0
			if len(f.Upstreams) == 0 && len(f.Draining) == 0 {
				return
			}
		} else {
			var shown *liveSession
			if slot := slots[""]; slot != nil && slot.active != nil {
				shown = slot.active
				st := shown.snapshot()
				f.Connected, f.SessionID, f.Hub = st.Connected, st.SessionID, st.Hub
				if st.Connected {
					since := st.Since.UTC()
					f.ConnectedSince = &since
				}
				if st.LastError != "" {
					at := st.LastErrorAt.UTC()
					f.LastError, f.LastErrorAt = st.LastError, &at
				}
			}
			if shown == nil {
				for _, l := range olds {
					if l.draining && l.snapshot().Connected {
						shown = l
						break
					}
				}
			}
			if shown == nil {
				return
			}
			f.Site, f.HubURL = shown.cfg.Site, shown.cfg.Upstream.URL
			for _, s := range shown.handler.Snapshot() {
				f.Services = append(f.Services, status.Service{
					Name:          s.Name,
					Kind:          s.Kind,
					Healthy:       s.Healthy,
					Health:        s.Health,
					InFlight:      s.InFlight,
					MaxConcurrent: s.MaxConcurrent,
					Requests1h:    s.Requests,
					Errors1h:      s.Errors,
				})
			}
		}
		if err := status.Write(statusPath, f); err != nil {
			if lastWriteOK {
				logger.Printf("cannot write the status file %s: %v", statusPath, err)
			}
			lastWriteOK = false
		} else {
			lastWriteOK = true
		}
	}

	// retire parks a session that should just end and have its handler closed.
	retire := func(l *liveSession) {
		l.stopEstablishTimer()
		l.cancel()
		olds = append(olds, l)
	}
	stopAll := func() {
		for _, l := range olds {
			l.cancel()
		}
	}
	// finish ends everything and waits for the sessions to exit.
	finish := func() {
		for _, slot := range slots {
			if slot.next != nil {
				retire(slot.next)
				slot.next = nil
			}
			if slot.active != nil {
				retire(slot.active)
				slot.active = nil
			}
		}
		for running > 0 {
			l := <-exited
			running--
			l.stopEstablishTimer()
			l.handler.Close()
		}
	}
	defer func() { finish() }()

	applyStatusPath := func(newPath string) {
		if newPath != "" && newPath != statusPath {
			status.Remove(statusPath)
			statusPath = newPath
		}
	}

	writeStatus()
	for {
		if stopping && !hasLiveSessions() && len(olds) == 0 {
			return nil
		}
		select {
		case <-changed:
			writeStatus()
		case <-tick.C:
			writeStatus()
		case l := <-exited:
			running--
			l.stopEstablishTimer()
			slot := slots[l.upstream]
			switch {
			case slot != nil && l == slot.active:
				slot.active = nil
				l.handler.Close()
				if errors.Is(l.err, context.Canceled) || l.err == nil {
					if !hasLiveSessions() && len(olds) == 0 {
						return nil
					}
					break
				}
				return l.err
			case slot != nil && l == slot.next:
				prefix := ""
				if l.upstream != "" {
					prefix = "upstream " + l.upstream + ": "
				}
				logger.Printf("reload: %sthe new session ended before it was established (%v); keeping the previous session", prefix, l.err)
				l.handler.Close()
				slot.next = nil
			default:
				for i, old := range olds {
					if old != l {
						continue
					}
					olds = append(olds[:i], olds[i+1:]...)
					if l.timer != nil {
						l.timer.Stop()
					}
					l.handler.Close()
					prefix := ""
					if l.upstream != "" {
						prefix = "upstream " + l.upstream + " "
					}
					switch {
					case !l.draining:
					case l.err == nil:
						logger.Printf("%ssession %s drained and closed", prefix, l.snapshot().SessionID)
					default:
						logger.Printf("%ssession %s ended before its streams finished", prefix, l.snapshot().SessionID)
					}
					break
				}
			}
			writeStatus()
		case l := <-upCh:
			slot := slots[l.upstream]
			if slot == nil || slot.next != l {
				continue
			}
			// The new session is established: it serves from now on, and the
			// previous one drains.
			l.stopEstablishTimer()
			previous := slot.active
			slot.active, slot.next = l, nil
			if previous != nil {
				bound := connector.DrainBound(previous.cfg)
				previous.startDrain(bound, logger)
				olds = append(olds, previous)
				prefix := ""
				if l.upstream != "" {
					prefix = "upstream " + l.upstream + ": "
				}
				logger.Printf("configuration reloaded: %ssession %s serves the new configuration; session %s drains for up to %s and its streams finish", prefix, l.snapshot().SessionID, previous.snapshot().SessionID, bound)
			}
			if pendingStatusPath != "" {
				applyStatusPath(pendingStatusPath)
				pendingStatusPath = ""
			}
			writeStatus()
		case l := <-timeoutCh:
			slot := slots[l.upstream]
			if slot == nil || slot.next != l {
				continue
			}
			l.establishTimer = nil
			st := l.snapshot()
			reason := "no connection attempt has completed"
			if st.LastError != "" {
				reason = "last error: " + st.LastError
			}
			prefix := ""
			if l.upstream != "" {
				prefix = "upstream " + l.upstream + ": "
			}
			logger.Printf("reload failed: %sthe new session was not established within %s (%s); keeping the previous session and configuration", prefix, o.establishTimeout, reason)
			retire(l)
			slot.next = nil
		case <-stopTimeout:
			logger.Printf("drain timeout reached; ending the streams still running")
			stopAll()
			stopTimeout = nil
		case sig := <-o.signals:
			switch sig {
			case syscall.SIGUSR1:
				for _, h := range handlers() {
					if err := h.ReopenLogs(); err != nil {
						logger.Printf("access log reopen failed: %v", err)
					}
				}
			case syscall.SIGHUP:
				if stopping {
					continue
				}
				replacement, err := config.Load(path)
				if err != nil {
					logger.Printf("reload rejected, keeping the running configuration: %v", err)
					continue
				}
				newSlices := replacement.Split()
				newByName := make(map[string]*config.Config, len(newSlices))
				newOrder := make([]string, 0, len(newSlices))
				for _, sc := range newSlices {
					name := sc.Upstream.Name
					newByName[name] = sc
					newOrder = append(newOrder, name)
				}

				// Determine which upstreams changed. In single-upstream mode
				// (or when nothing in a multi-upstream file changed), roll
				// every session over so SIGHUP can still bounce connections
				// or pick up external secret files.
				var toStart []*config.Config
				var removed []string
				changedAny := replacement.MultiUpstream() != multi
				for name := range slots {
					if _, ok := newByName[name]; !ok {
						removed = append(removed, name)
						changedAny = true
					}
				}
				for _, sc := range newSlices {
					slot := slots[sc.Upstream.Name]
					if slot == nil || slot.active == nil || !sc.UpstreamEqual(slot.active.cfg) {
						toStart = append(toStart, sc)
						changedAny = true
					}
				}
				if !changedAny {
					toStart = newSlices
				}

				newHandlers, err := prepareHandlers(toStart)
				if err != nil {
					logger.Printf("reload rejected, keeping the running configuration: %v", err)
					continue
				}

				// Drain removed upstreams.
				for _, name := range removed {
					slot := slots[name]
					if slot.next != nil {
						retire(slot.next)
						slot.next = nil
					}
					if slot.active != nil {
						bound := connector.DrainBound(slot.active.cfg)
						slot.active.startDrain(bound, logger)
						olds = append(olds, slot.active)
						logger.Printf("reload: upstream %s removed; session %s drains for up to %s", name, slot.active.snapshot().SessionID, bound)
					}
					delete(slots, name)
				}

				// Start added or changed upstreams.
				anyNext := false
				for i, sc := range toStart {
					name := sc.Upstream.Name
					nh := newHandlers[i]
					slot := slots[name]
					if slot == nil || slot.active == nil {
						s := start(name, sc, nh)
						slots[name] = &upstreamSlot{name: name, active: s}
						logger.Printf("reload: upstream %s added and starting", name)
						continue
					}
					if slot.next != nil {
						logger.Print("reload: replacing the reload still waiting for its session")
						retire(slot.next)
					}
					nh.InheritStats(slot.active.handler)
					nl := start(name, sc, nh)
					nl.establishTimer = time.AfterFunc(o.establishTimeout, func() { timeoutCh <- nl })
					slot.next = nl
					anyNext = true
					if name != "" {
						logger.Printf("reload: upstream %s: new session starting; the current session keeps serving until it is up (waiting up to %s)", name, o.establishTimeout)
					} else {
						logger.Printf("reload: new session starting; the current session keeps serving until it is up (waiting up to %s)", o.establishTimeout)
					}
				}

				order = newOrder
				topSite = replacement.Site
				multi = replacement.MultiUpstream()
				if replacement.StatusFile != statusPath {
					if anyNext {
						pendingStatusPath = replacement.StatusFile
					} else {
						applyStatusPath(replacement.StatusFile)
					}
				}
				writeStatus()
			default:
				if stopping {
					logger.Print("second stop signal: stopping now")
					stopAll()
					continue
				}
				stopping = true
				logger.Printf("stopping: draining the session (up to %s); signal again to stop at once", o.drainTimeout)
				for _, name := range order {
					slot := slots[name]
					if slot == nil {
						continue
					}
					if slot.next != nil {
						slot.next.stopEstablishTimer()
						if slot.next.snapshot().Connected {
							slot.next.startDrain(o.drainTimeout, logger)
							olds = append(olds, slot.next)
						} else {
							retire(slot.next)
						}
						slot.next = nil
					}
					if slot.active != nil {
						slot.active.startDrain(o.drainTimeout, logger)
						olds = append(olds, slot.active)
						slot.active = nil
					}
				}
				slots = map[string]*upstreamSlot{}
				stopTimeout = time.After(o.drainTimeout)
				writeStatus()
			}
		}
	}
}

// prepareHandlers validates every slice's upstream and builds its Connector
// handler atomically: if any fails, previously created handlers are closed.
func prepareHandlers(slices []*config.Config) ([]*connector.Connector, error) {
	hs := make([]*connector.Connector, 0, len(slices))
	for _, sc := range slices {
		if err := session.ValidateConfig(context.Background(), sc); err != nil {
			for _, h := range hs {
				h.Close()
			}
			return nil, err
		}
		h, err := connector.New(sc)
		if err != nil {
			for _, h := range hs {
				h.Close()
			}
			return nil, err
		}
		hs = append(hs, h)
	}
	return hs, nil
}
